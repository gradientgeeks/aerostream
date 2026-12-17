package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	pb "github.com/gradientgeeks/aerostream/go-controller/proto/aeromq"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// stringSliceFlag allows a flag (e.g. --set k=v or --delete k) to be repeated.
type stringSliceFlag []string

func (s *stringSliceFlag) String() string { return strings.Join(*s, ",") }
func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

// normalizeHTTPAddr ensures the controller HTTP address has an explicit scheme
// (https:// when TLS is enabled, http:// otherwise) and no trailing slash.
func normalizeHTTPAddr(addr string, useTLS bool) string {
	addr = strings.TrimSpace(addr)
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		if useTLS {
			addr = "https://" + addr
		} else {
			addr = "http://" + addr
		}
	}
	return strings.TrimRight(addr, "/")
}

// newAdminHTTPClient builds an HTTP client configured with TLS/CA settings
// matching the global CLI flags.
func newAdminHTTPClient(useTLS bool, caFile, serverName string) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if useTLS || caFile != "" {
		tlsCfg := &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: serverName,
		}
		if caFile != "" {
			pemBytes, err := os.ReadFile(caFile)
			if err != nil {
				return nil, fmt.Errorf("failed to read CA file %q: %w", caFile, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("failed to parse CA certificates in %q", caFile)
			}
			tlsCfg.RootCAs = pool
		}
		transport.TLSClientConfig = tlsCfg
	}
	return &http.Client{
		Timeout:   15 * time.Second,
		Transport: transport,
	}, nil
}

// doAdminHTTP sends a REST request with optional JSON payload and Bearer token.
func doAdminHTTP(client *http.Client, method, targetURL, token string, payload any) ([]byte, int, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to marshal request body: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, targetURL, bodyReader)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to create HTTP request: %w", err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("HTTP %s %s failed: %w", method, targetURL, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("failed to read response body: %w", err)
	}
	return body, resp.StatusCode, nil
}

func dialControllerGRPC(addr string) (*grpc.ClientConn, error) {
	var transportCreds credentials.TransportCredentials
	if tlsEnabled {
		if tlsCAFile != "" {
			c, err := credentials.NewClientTLSFromFile(tlsCAFile, tlsServerName)
			if err != nil {
				return nil, fmt.Errorf("failed to load CA cert: %w", err)
			}
			transportCreds = c
		} else {
			transportCreds = credentials.NewTLS(&tls.Config{
				MinVersion: tls.VersionTLS12,
				ServerName: tlsServerName,
			})
		}
	} else {
		transportCreds = insecure.NewCredentials()
	}

	opts := []grpc.DialOption{grpc.WithTransportCredentials(transportCreds)}
	if authToken != "" {
		opts = append(opts, grpc.WithPerRPCCredentials(bearerToken{
			token:      authToken,
			requireTLS: tlsEnabled,
		}))
	}

	conn, err := grpc.Dial(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to controller gRPC: %w", err)
	}
	return conn, nil
}

func writeOutput(w io.Writer, asJSON bool, data any, humanFn func(io.Writer)) error {
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(data)
	}
	humanFn(w)
	return nil
}

func decodeOrRawJSON(body []byte) any {
	var parsed any
	if err := json.Unmarshal(body, &parsed); err == nil {
		return parsed
	}
	return map[string]string{"raw": strings.TrimSpace(string(body))}
}

// ---------------------------------------------------------------------------
// Topic Admin (gRPC AdminService & DiscoveryService)
// ---------------------------------------------------------------------------

func runDeleteTopic(ctx context.Context, admin pb.AdminServiceClient, topic string, w io.Writer, asJSON bool) error {
	resp, err := admin.DeleteTopic(ctx, &pb.DeleteTopicRequest{Topic: topic})
	if err != nil {
		return fmt.Errorf("DeleteTopic RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("delete-topic failed (code %d): %s", resp.ErrorCode, resp.Message)
	}
	return writeOutput(w, asJSON, map[string]any{
		"topic":      topic,
		"success":    resp.Success,
		"message":    resp.Message,
		"error_code": resp.ErrorCode,
	}, func(w io.Writer) {
		fmt.Fprintf(w, "Topic %q deleted: %s\n", topic, resp.Message)
	})
}

func runCreatePartitions(ctx context.Context, admin pb.AdminServiceClient, topic string, newTotal uint32, validateOnly bool, w io.Writer, asJSON bool) error {
	resp, err := admin.CreatePartitions(ctx, &pb.CreatePartitionsRequest{
		Topic:        topic,
		NewTotal:     newTotal,
		ValidateOnly: validateOnly,
	})
	if err != nil {
		return fmt.Errorf("CreatePartitions RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("create-partitions failed (code %d): %s", resp.ErrorCode, resp.Message)
	}
	return writeOutput(w, asJSON, map[string]any{
		"topic":         topic,
		"new_total":     newTotal,
		"validate_only": validateOnly,
		"success":       resp.Success,
		"message":       resp.Message,
	}, func(w io.Writer) {
		fmt.Fprintf(w, "Topic %q partitions updated to %d: %s\n", topic, newTotal, resp.Message)
	})
}

func runDescribeConfigs(ctx context.Context, disc pb.DiscoveryServiceClient, topic string, w io.Writer, asJSON bool) error {
	resp, err := disc.GetMetadata(ctx, &pb.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return fmt.Errorf("GetMetadata RPC failed: %w", err)
	}
	var found *pb.TopicMetadata
	for _, t := range resp.Topics {
		if t.Topic == topic {
			found = t
			break
		}
	}
	if found == nil {
		return fmt.Errorf("topic %q not found", topic)
	}
	configs := found.Configs
	if configs == nil {
		configs = map[string]string{}
	}
	return writeOutput(w, asJSON, map[string]any{
		"topic":   topic,
		"configs": configs,
	}, func(w io.Writer) {
		fmt.Fprintf(w, "Configs for topic %q:\n", topic)
		if len(configs) == 0 {
			fmt.Fprintln(w, "  (none)")
			return
		}
		keys := make([]string, 0, len(configs))
		for k := range configs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "  KEY\tVALUE")
		for _, k := range keys {
			fmt.Fprintf(tw, "  %s\t%s\n", k, configs[k])
		}
		tw.Flush()
	})
}

type alterConfigOpts struct {
	topic        string
	set          map[string]string
	del          []string
	replaceAll   bool
	validateOnly bool
}

func parseAlterConfigArgs(args []string) (*alterConfigOpts, error) {
	if len(args) < 1 {
		return nil, fmt.Errorf("usage: alter-config <topic> [--set k=v ...] [--delete k ...] [--replace-all] [--validate-only] [k=v ...]")
	}
	topic := args[0]
	fs := flag.NewFlagSet("alter-config", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var setFlags stringSliceFlag
	var delFlags stringSliceFlag
	replaceAll := fs.Bool("replace-all", false, "Replace all topic configs with the provided set")
	validateOnly := fs.Bool("validate-only", false, "Validate config changes without applying")
	fs.Var(&setFlags, "set", "Set config key=value (repeatable)")
	fs.Var(&delFlags, "delete", "Delete config key (repeatable)")
	if err := fs.Parse(args[1:]); err != nil {
		return nil, err
	}
	setMap := make(map[string]string)
	for _, kv := range append(setFlags, fs.Args()...) {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("invalid config entry %q (expected key=value)", kv)
		}
		setMap[strings.TrimSpace(k)] = v
	}
	if len(setMap) == 0 && len(delFlags) == 0 {
		return nil, fmt.Errorf("at least one --set k=v or --delete k is required")
	}
	return &alterConfigOpts{
		topic:        topic,
		set:          setMap,
		del:          delFlags,
		replaceAll:   *replaceAll,
		validateOnly: *validateOnly,
	}, nil
}

func runAlterConfig(ctx context.Context, admin pb.AdminServiceClient, opts *alterConfigOpts, w io.Writer, asJSON bool) error {
	resp, err := admin.AlterTopicConfigs(ctx, &pb.AlterTopicConfigsRequest{
		Topic:        opts.topic,
		Set:          opts.set,
		Delete:       opts.del,
		ReplaceAll:   opts.replaceAll,
		ValidateOnly: opts.validateOnly,
	})
	if err != nil {
		return fmt.Errorf("AlterTopicConfigs RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("alter-config failed (code %d): %s", resp.ErrorCode, resp.Message)
	}
	return writeOutput(w, asJSON, map[string]any{
		"topic":         opts.topic,
		"set":           opts.set,
		"delete":        opts.del,
		"replace_all":   opts.replaceAll,
		"validate_only": opts.validateOnly,
		"success":       resp.Success,
		"message":       resp.Message,
	}, func(w io.Writer) {
		fmt.Fprintf(w, "Updated configs for topic %q: %s\n", opts.topic, resp.Message)
	})
}

func runElectLeaders(ctx context.Context, admin pb.AdminServiceClient, topic string, partition uint32, unclean bool, w io.Writer, asJSON bool) error {
	electionType := int32(0)
	typeLabel := "preferred"
	if unclean {
		electionType = 1
		typeLabel = "unclean"
	}
	resp, err := admin.ElectLeaders(ctx, &pb.ElectLeadersRequest{
		Topic:        topic,
		Partition:    partition,
		ElectionType: electionType,
	})
	if err != nil {
		return fmt.Errorf("ElectLeaders RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("elect-leaders failed (code %d): %s", resp.ErrorCode, resp.Message)
	}
	return writeOutput(w, asJSON, map[string]any{
		"topic":         topic,
		"partition":     partition,
		"election_type": typeLabel,
		"success":       resp.Success,
		"message":       resp.Message,
	}, func(w io.Writer) {
		fmt.Fprintf(w, "Leader election (%s) for %s[%d]: %s\n", typeLabel, topic, partition, resp.Message)
	})
}

// ---------------------------------------------------------------------------
// Consumer Groups & Lag (REST)
// ---------------------------------------------------------------------------

type restConsumerGroup struct {
	GroupID    string   `json:"group_id"`
	State      string   `json:"state"`
	Protocol   string   `json:"protocol"`
	Generation uint32   `json:"generation"`
	Members    []any    `json:"members"`
	Topics     []string `json:"topics"`
}

type restPartitionLag struct {
	GroupID         string `json:"group_id"`
	Topic           string `json:"topic"`
	Partition       uint32 `json:"partition"`
	CommittedOffset int64  `json:"committed_offset"`
	HighWatermark   int64  `json:"high_watermark"`
	Lag             int64  `json:"lag"`
}

func runListGroups(client *http.Client, baseURL, token string, w io.Writer, asJSON bool) error {
	body, status, err := doAdminHTTP(client, http.MethodGet, baseURL+"/api/groups", token, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("list-groups failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	var groups []restConsumerGroup
	if err := json.Unmarshal(body, &groups); err != nil {
		return fmt.Errorf("failed to decode groups response: %w", err)
	}
	return writeOutput(w, asJSON, groups, func(w io.Writer) {
		if len(groups) == 0 {
			fmt.Fprintln(w, "No consumer groups found.")
			return
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "GROUP ID\tSTATE\tPROTOCOL\tGENERATION\tMEMBERS")
		for _, g := range groups {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\n", g.GroupID, g.State, g.Protocol, g.Generation, len(g.Members))
		}
		tw.Flush()
	})
}

func runDescribeLag(client *http.Client, baseURL, token, filterGroup string, w io.Writer, asJSON bool) error {
	body, status, err := doAdminHTTP(client, http.MethodGet, baseURL+"/api/lag", token, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("describe-lag failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	var lags []restPartitionLag
	if err := json.Unmarshal(body, &lags); err != nil {
		return fmt.Errorf("failed to decode lag response: %w", err)
	}
	if filterGroup != "" {
		filtered := make([]restPartitionLag, 0, len(lags))
		for _, l := range lags {
			if l.GroupID == filterGroup {
				filtered = append(filtered, l)
			}
		}
		lags = filtered
	}
	sort.Slice(lags, func(i, j int) bool {
		if lags[i].GroupID != lags[j].GroupID {
			return lags[i].GroupID < lags[j].GroupID
		}
		if lags[i].Topic != lags[j].Topic {
			return lags[i].Topic < lags[j].Topic
		}
		return lags[i].Partition < lags[j].Partition
	})
	return writeOutput(w, asJSON, lags, func(w io.Writer) {
		if len(lags) == 0 {
			fmt.Fprintln(w, "No consumer lag records found.")
			return
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "GROUP\tTOPIC\tPARTITION\tCOMMITTED\tHIGH WATERMARK\tLAG")
		for _, l := range lags {
			fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%d\t%d\n", l.GroupID, l.Topic, l.Partition, l.CommittedOffset, l.HighWatermark, l.Lag)
		}
		tw.Flush()
	})
}

// ---------------------------------------------------------------------------
// ACLs & Users (REST)
// ---------------------------------------------------------------------------

type restACLRule struct {
	ID           string `json:"id,omitempty"`
	Principal    string `json:"principal"`
	ResourceType string `json:"resource_type"`
	ResourceName string `json:"resource_name"`
	Operation    string `json:"operation"`
	Permission   string `json:"permission"`
}

type restUser struct {
	Username  string `json:"username"`
	Role      string `json:"role"`
	CreatedAt string `json:"created_at,omitempty"`
}

func runListACLs(client *http.Client, baseURL, token string, w io.Writer, asJSON bool) error {
	body, status, err := doAdminHTTP(client, http.MethodGet, baseURL+"/api/acls", token, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("list-acls failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	var rules []restACLRule
	if err := json.Unmarshal(body, &rules); err != nil {
		return fmt.Errorf("failed to decode ACLs response: %w", err)
	}
	return writeOutput(w, asJSON, rules, func(w io.Writer) {
		if len(rules) == 0 {
			fmt.Fprintln(w, "No ACL rules configured.")
			return
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "ID\tPRINCIPAL\tRESOURCE TYPE\tRESOURCE NAME\tOPERATION\tPERMISSION")
		for _, r := range rules {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", r.ID, r.Principal, r.ResourceType, r.ResourceName, r.Operation, r.Permission)
		}
		tw.Flush()
	})
}

func runCreateACL(client *http.Client, baseURL, token string, rule restACLRule, w io.Writer, asJSON bool) error {
	body, status, err := doAdminHTTP(client, http.MethodPost, baseURL+"/api/acls", token, rule)
	if err != nil {
		return err
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return fmt.Errorf("create-acl failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	var created restACLRule
	if err := json.Unmarshal(body, &created); err != nil {
		return fmt.Errorf("failed to decode created ACL: %w", err)
	}
	return writeOutput(w, asJSON, created, func(w io.Writer) {
		fmt.Fprintf(w, "Created ACL %s: %s %s %s:%s (%s)\n", created.ID, created.Permission, created.Operation, created.ResourceType, created.ResourceName, created.Principal)
	})
}

func runDeleteACL(client *http.Client, baseURL, token, ruleID string, w io.Writer, asJSON bool) error {
	target := fmt.Sprintf("%s/api/acls/%s", baseURL, url.PathEscape(ruleID))
	body, status, err := doAdminHTTP(client, http.MethodDelete, target, token, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("delete-acl failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	return writeOutput(w, asJSON, decodeOrRawJSON(body), func(w io.Writer) {
		fmt.Fprintf(w, "Deleted ACL %s\n", ruleID)
	})
}

func runListUsers(client *http.Client, baseURL, token string, w io.Writer, asJSON bool) error {
	body, status, err := doAdminHTTP(client, http.MethodGet, baseURL+"/api/users", token, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("list-users failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	var users []restUser
	if err := json.Unmarshal(body, &users); err != nil {
		return fmt.Errorf("failed to decode users response: %w", err)
	}
	return writeOutput(w, asJSON, users, func(w io.Writer) {
		if len(users) == 0 {
			fmt.Fprintln(w, "No users found.")
			return
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "USERNAME\tROLE\tCREATED AT")
		for _, u := range users {
			fmt.Fprintf(tw, "%s\t%s\t%s\n", u.Username, u.Role, u.CreatedAt)
		}
		tw.Flush()
	})
}

func runCreateUser(client *http.Client, baseURL, token, username, role string, w io.Writer, asJSON bool) error {
	payload := restUser{Username: username, Role: role}
	body, status, err := doAdminHTTP(client, http.MethodPost, baseURL+"/api/users", token, payload)
	if err != nil {
		return err
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return fmt.Errorf("create-user failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	var created restUser
	if err := json.Unmarshal(body, &created); err != nil {
		return fmt.Errorf("failed to decode created user: %w", err)
	}
	return writeOutput(w, asJSON, created, func(w io.Writer) {
		fmt.Fprintf(w, "Created user %q with role %s\n", created.Username, created.Role)
	})
}

// ---------------------------------------------------------------------------
// Schema Registry (REST)
// ---------------------------------------------------------------------------

func loadSchemaContent(inlineSchema, filePath string) (string, error) {
	if filePath != "" {
		raw, err := os.ReadFile(filePath)
		if err != nil {
			return "", fmt.Errorf("failed to read schema file %q: %w", filePath, err)
		}
		return string(raw), nil
	}
	if strings.HasPrefix(inlineSchema, "@") {
		raw, err := os.ReadFile(strings.TrimPrefix(inlineSchema, "@"))
		if err != nil {
			return "", fmt.Errorf("failed to read schema file %q: %w", inlineSchema, err)
		}
		return string(raw), nil
	}
	if strings.TrimSpace(inlineSchema) == "" {
		return "", fmt.Errorf("schema content is required (use --schema or --file)")
	}
	return inlineSchema, nil
}

func runListSubjects(client *http.Client, baseURL, token string, w io.Writer, asJSON bool) error {
	body, status, err := doAdminHTTP(client, http.MethodGet, baseURL+"/subjects", token, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("list-subjects failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	var subjects []string
	if err := json.Unmarshal(body, &subjects); err != nil {
		return fmt.Errorf("failed to decode subjects response: %w", err)
	}
	return writeOutput(w, asJSON, subjects, func(w io.Writer) {
		if len(subjects) == 0 {
			fmt.Fprintln(w, "No schema subjects registered.")
			return
		}
		for _, s := range subjects {
			fmt.Fprintln(w, s)
		}
	})
}

func runGetSchema(client *http.Client, baseURL, token, subject, version string, w io.Writer, asJSON bool) error {
	if version == "" {
		version = "latest"
	}
	target := fmt.Sprintf("%s/subjects/%s/versions/%s", baseURL, url.PathEscape(subject), url.PathEscape(version))
	body, status, err := doAdminHTTP(client, http.MethodGet, target, token, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("get-schema failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	var parsed map[string]any
	if err := json.Unmarshal(body, &parsed); err != nil {
		return fmt.Errorf("failed to decode schema response: %w", err)
	}
	return writeOutput(w, asJSON, parsed, func(w io.Writer) {
		fmt.Fprintf(w, "Subject: %v\nVersion: %v\nID:      %v\nType:    %v\nSchema:  %v\n",
			parsed["subject"], parsed["version"], parsed["id"], parsed["schemaType"], parsed["schema"])
	})
}

func runRegisterSchema(client *http.Client, baseURL, token, subject, schemaType, schemaStr string, w io.Writer, asJSON bool) error {
	payload := map[string]string{
		"schema": schemaStr,
	}
	if schemaType != "" {
		payload["schemaType"] = strings.ToUpper(schemaType)
	}
	target := fmt.Sprintf("%s/subjects/%s/versions", baseURL, url.PathEscape(subject))
	body, status, err := doAdminHTTP(client, http.MethodPost, target, token, payload)
	if err != nil {
		return err
	}
	if status != http.StatusOK && status != http.StatusCreated {
		return fmt.Errorf("register-schema failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	var parsed map[string]any
	if err := json.Unmarshal(body, &parsed); err != nil {
		return fmt.Errorf("failed to decode register-schema response: %w", err)
	}
	return writeOutput(w, asJSON, parsed, func(w io.Writer) {
		fmt.Fprintf(w, "Registered schema for subject %q with ID %v\n", subject, parsed["id"])
	})
}

func runCheckCompatibility(client *http.Client, baseURL, token, subject, version, schemaType, schemaStr string, w io.Writer, asJSON bool) error {
	if version == "" {
		version = "latest"
	}
	payload := map[string]string{
		"schema": schemaStr,
	}
	if schemaType != "" {
		payload["schemaType"] = strings.ToUpper(schemaType)
	}
	target := fmt.Sprintf("%s/compatibility/subjects/%s/versions/%s", baseURL, url.PathEscape(subject), url.PathEscape(version))
	body, status, err := doAdminHTTP(client, http.MethodPost, target, token, payload)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("check-compatibility failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	var parsed struct {
		IsCompatible bool `json:"is_compatible"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return fmt.Errorf("failed to decode compatibility response: %w", err)
	}
	return writeOutput(w, asJSON, parsed, func(w io.Writer) {
		fmt.Fprintf(w, "Subject %q (version %s) compatible: %v\n", subject, version, parsed.IsCompatible)
	})
}

// ---------------------------------------------------------------------------
// Cluster Operations (REST): drain-broker, leave-controller
// ---------------------------------------------------------------------------

func runDrainBroker(client *http.Client, baseURL, token, brokerID string, w io.Writer, asJSON bool) error {
	target := fmt.Sprintf("%s/api/brokers/%s/drain", baseURL, url.PathEscape(brokerID))
	body, status, err := doAdminHTTP(client, http.MethodPost, target, token, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("drain-broker failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	return writeOutput(w, asJSON, decodeOrRawJSON(body), func(w io.Writer) {
		fmt.Fprintf(w, "Broker %s drained successfully: %s\n", brokerID, strings.TrimSpace(string(body)))
	})
}

func runLeaveController(client *http.Client, baseURL, token, nodeID string, w io.Writer, asJSON bool) error {
	target := fmt.Sprintf("%s/leave?id=%s", baseURL, url.QueryEscape(nodeID))
	body, status, err := doAdminHTTP(client, http.MethodPost, target, token, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("leave-controller failed (HTTP %d): %s", status, strings.TrimSpace(string(body)))
	}
	return writeOutput(w, asJSON, decodeOrRawJSON(body), func(w io.Writer) {
		fmt.Fprintf(w, "Node %s removed from Raft configuration: %s\n", nodeID, strings.TrimSpace(string(body)))
	})
}

// parseUint32Arg parses a non-negative 32-bit integer argument.
func parseUint32Arg(raw, name string) (uint32, error) {
	v, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", name, raw, err)
	}
	return uint32(v), nil
}
