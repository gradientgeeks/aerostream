package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"time"

	pb "github.com/gradientgeeks/aerostream/go-controller/proto/aeromq"
)

// Security and output settings shared across gRPC, HTTP REST, and TCP
// data-plane connections. Populated from CLI flags / env in main().
var (
	tlsEnabled    bool
	tlsCAFile     string
	tlsServerName string
	authToken     string
	httpAddrFlag  string
	jsonOutput    bool
)

// bearerToken attaches an "authorization: Bearer <token>" header to every gRPC
// call. RequireTransportSecurity matches whether --tls is enabled.
type bearerToken struct {
	token      string
	requireTLS bool
}

func (b bearerToken) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + b.token}, nil
}
func (b bearerToken) RequireTransportSecurity() bool { return b.requireTLS }

func main() {
	defaultHTTP := os.Getenv("AEROSTREAM_HTTP_ADDR")
	if defaultHTTP == "" {
		defaultHTTP = "127.0.0.1:9001"
	}
	controllerAddr := flag.String("controller", "127.0.0.1:8001", "Go controller gRPC address")
	flag.StringVar(&httpAddrFlag, "http", defaultHTTP, "Go controller HTTP REST address (or AEROSTREAM_HTTP_ADDR env)")
	flag.BoolVar(&tlsEnabled, "tls", false, "Use TLS for controller gRPC/HTTP and broker data-plane connections")
	flag.StringVar(&tlsCAFile, "ca", "", "CA certificate (PEM) used to verify server TLS certs")
	flag.StringVar(&tlsServerName, "tls-server-name", "", "Override the server name used for TLS verification")
	flag.StringVar(&authToken, "token", os.Getenv("AEROMQ_TOKEN"), "Bearer token for authentication (or AEROMQ_TOKEN env)")
	flag.BoolVar(&jsonOutput, "json", false, "Output machine-readable JSON")
	flag.Parse()

	args := flag.Args()
	if len(args) < 1 {
		printUsage()
		os.Exit(1)
	}

	cmd := args[0]
	switch cmd {
	case "metadata":
		handleMetadata(*controllerAddr)
	case "create-topic":
		if len(args) < 4 {
			log.Fatalf("Usage: client create-topic <topic> <partitions> <replication_factor>")
		}
		var partitions, repFactor int
		_, err := fmt.Sscanf(args[2], "%d", &partitions)
		if err != nil {
			log.Fatalf("Invalid partitions: %v", err)
		}
		_, err = fmt.Sscanf(args[3], "%d", &repFactor)
		if err != nil {
			log.Fatalf("Invalid replication factor: %v", err)
		}
		handleCreateTopic(*controllerAddr, args[1], uint32(partitions), uint32(repFactor))
	case "produce":
		if len(args) < 4 {
			log.Fatalf("Usage: client produce <topic> <partition> <message>")
		}
		var partition int
		_, err := fmt.Sscanf(args[2], "%d", &partition)
		if err != nil {
			log.Fatalf("Invalid partition: %v", err)
		}
		handleProduce(*controllerAddr, args[1], uint32(partition), args[3])
	case "consume":
		if len(args) < 4 {
			log.Fatalf("Usage: client consume <topic> <partition> <offset> [--follow]")
		}
		var partition int
		var offset int64
		_, err := fmt.Sscanf(args[2], "%d", &partition)
		if err != nil {
			log.Fatalf("Invalid partition: %v", err)
		}
		_, err = fmt.Sscanf(args[3], "%d", &offset)
		if err != nil {
			log.Fatalf("Invalid offset: %v", err)
		}
		
		follow := false
		if len(args) > 4 && args[4] == "--follow" {
			follow = true
		}
		handleConsume(*controllerAddr, args[1], uint32(partition), uint64(offset), follow)
	case "consume-group":
		if len(args) < 3 {
			log.Fatalf("Usage: client consume-group <topic> <group-id> [--follow]")
		}
		follow := false
		if len(args) > 3 && args[3] == "--follow" {
			follow = true
		}
		handleConsumeGroup(*controllerAddr, args[1], args[2], follow)
	case "integration-test":
		handleIntegrationTest(*controllerAddr)
	case "bench":
		benchCmd := flag.NewFlagSet("bench", flag.ExitOnError)
		producers := benchCmd.Int("producers", 10, "number of concurrent worker goroutines")
		messages := benchCmd.Int("messages", 1000, "total messages per producer")
		size := benchCmd.Int("size", 1024, "payload size in bytes")
		topic := benchCmd.String("topic", "bench-test", "target topic")
		partition := benchCmd.Int("partition", 0, "target partition")
		_ = benchCmd.Parse(args[1:])
		handleBenchmark(*controllerAddr, *topic, uint32(*partition), *producers, *messages, *size)
	case "drain-broker":
		if len(args) < 2 {
			log.Fatalf("Usage: client drain-broker <broker_id> [http_addr]")
		}
		httpAddr := httpAddrFlag
		if len(args) > 2 {
			httpAddr = args[2]
		}
		handleDrainBroker(httpAddr, args[1])
	case "leave-controller":
		if len(args) < 2 {
			log.Fatalf("Usage: client leave-controller <node_id> [http_addr]")
		}
		httpAddr := httpAddrFlag
		if len(args) > 2 {
			httpAddr = args[2]
		}
		handleLeaveController(httpAddr, args[1])
	case "delete-topic":
		if len(args) < 2 {
			log.Fatalf("Usage: client delete-topic <topic>")
		}
		conn, err := dialControllerGRPC(*controllerAddr)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		if err := runDeleteTopic(context.Background(), pb.NewAdminServiceClient(conn), args[1], os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "create-partitions":
		if len(args) < 3 {
			log.Fatalf("Usage: client create-partitions <topic> <new_total> [--validate-only]")
		}
		newTotal, err := parseUint32Arg(args[2], "new_total")
		if err != nil {
			log.Fatal(err)
		}
		cpFS := flag.NewFlagSet("create-partitions", flag.ExitOnError)
		validateOnly := cpFS.Bool("validate-only", false, "Validate partition increase without applying")
		_ = cpFS.Parse(args[3:])
		conn, err := dialControllerGRPC(*controllerAddr)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		if err := runCreatePartitions(context.Background(), pb.NewAdminServiceClient(conn), args[1], newTotal, *validateOnly, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "describe-configs":
		if len(args) < 2 {
			log.Fatalf("Usage: client describe-configs <topic>")
		}
		conn, err := dialControllerGRPC(*controllerAddr)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		if err := runDescribeConfigs(context.Background(), pb.NewDiscoveryServiceClient(conn), args[1], os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "alter-config":
		opts, err := parseAlterConfigArgs(args[1:])
		if err != nil {
			log.Fatal(err)
		}
		conn, err := dialControllerGRPC(*controllerAddr)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		if err := runAlterConfig(context.Background(), pb.NewAdminServiceClient(conn), opts, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "elect-leaders":
		if len(args) < 3 {
			log.Fatalf("Usage: client elect-leaders <topic> <partition> [--unclean]")
		}
		partID, err := parseUint32Arg(args[2], "partition")
		if err != nil {
			log.Fatal(err)
		}
		elFS := flag.NewFlagSet("elect-leaders", flag.ExitOnError)
		unclean := elFS.Bool("unclean", false, "Perform unclean leader election instead of preferred")
		_ = elFS.Parse(args[3:])
		conn, err := dialControllerGRPC(*controllerAddr)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		if err := runElectLeaders(context.Background(), pb.NewAdminServiceClient(conn), args[1], partID, *unclean, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "list-groups":
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		if err := runListGroups(hc, baseURL, authToken, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "describe-lag":
		groupFilter := ""
		if len(args) > 1 {
			groupFilter = args[1]
		}
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		if err := runDescribeLag(hc, baseURL, authToken, groupFilter, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "list-acls":
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		if err := runListACLs(hc, baseURL, authToken, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "create-acl":
		aclFS := flag.NewFlagSet("create-acl", flag.ExitOnError)
		principal := aclFS.String("principal", "", "Principal (e.g. User:alice)")
		resType := aclFS.String("resource-type", "TOPIC", "Resource type: TOPIC | GROUP | CLUSTER")
		resName := aclFS.String("resource-name", "", "Resource name or pattern (e.g. orders-*)")
		operation := aclFS.String("operation", "", "Operation: READ | WRITE | DESCRIBE | ALTER | ALL")
		permission := aclFS.String("permission", "ALLOW", "Permission: ALLOW | DENY")
		_ = aclFS.Parse(args[1:])
		if *principal == "" || *resName == "" || *operation == "" {
			log.Fatalf("Usage: client create-acl --principal <p> --resource-type <type> --resource-name <name> --operation <op> [--permission ALLOW|DENY]")
		}
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		rule := restACLRule{
			Principal:    *principal,
			ResourceType: strings.ToUpper(*resType),
			ResourceName: *resName,
			Operation:    strings.ToUpper(*operation),
			Permission:   strings.ToUpper(*permission),
		}
		if err := runCreateACL(hc, baseURL, authToken, rule, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "delete-acl":
		if len(args) < 2 {
			log.Fatalf("Usage: client delete-acl <rule_id>")
		}
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		if err := runDeleteACL(hc, baseURL, authToken, args[1], os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "list-users":
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		if err := runListUsers(hc, baseURL, authToken, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "create-user":
		if len(args) < 2 {
			log.Fatalf("Usage: client create-user <username> [--role ADMIN|PRODUCER|CONSUMER|READONLY]")
		}
		uFS := flag.NewFlagSet("create-user", flag.ExitOnError)
		role := uFS.String("role", "READONLY", "User role: ADMIN | PRODUCER | CONSUMER | READONLY")
		_ = uFS.Parse(args[2:])
		if uFS.NArg() > 0 && *role == "READONLY" {
			*role = uFS.Arg(0)
		}
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		if err := runCreateUser(hc, baseURL, authToken, args[1], strings.ToUpper(*role), os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "list-subjects":
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		if err := runListSubjects(hc, baseURL, authToken, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "get-schema":
		if len(args) < 2 {
			log.Fatalf("Usage: client get-schema <subject> [version]")
		}
		version := "latest"
		if len(args) > 2 {
			version = args[2]
		}
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		if err := runGetSchema(hc, baseURL, authToken, args[1], version, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "register-schema":
		if len(args) < 2 {
			log.Fatalf("Usage: client register-schema <subject> [--type AVRO|JSON|PROTOBUF] (--schema <str> | --file <path>)")
		}
		rsFS := flag.NewFlagSet("register-schema", flag.ExitOnError)
		schemaType := rsFS.String("type", "AVRO", "Schema type: AVRO | JSON | PROTOBUF")
		inlineSchema := rsFS.String("schema", "", "Inline schema definition (or @path/to/file)")
		filePath := rsFS.String("file", "", "Path to schema definition file")
		_ = rsFS.Parse(args[2:])
		if *inlineSchema == "" && *filePath == "" && rsFS.NArg() > 0 {
			*inlineSchema = rsFS.Arg(0)
		}
		schemaStr, err := loadSchemaContent(*inlineSchema, *filePath)
		if err != nil {
			log.Fatal(err)
		}
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		if err := runRegisterSchema(hc, baseURL, authToken, args[1], *schemaType, schemaStr, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	case "check-compatibility":
		if len(args) < 2 {
			log.Fatalf("Usage: client check-compatibility <subject> [--version latest|N] [--type AVRO|JSON|PROTOBUF] (--schema <str> | --file <path>)")
		}
		ccFS := flag.NewFlagSet("check-compatibility", flag.ExitOnError)
		version := ccFS.String("version", "latest", "Target schema version (latest or version number)")
		schemaType := ccFS.String("type", "AVRO", "Schema type: AVRO | JSON | PROTOBUF")
		inlineSchema := ccFS.String("schema", "", "Inline schema definition (or @path/to/file)")
		filePath := ccFS.String("file", "", "Path to schema definition file")
		_ = ccFS.Parse(args[2:])
		if *inlineSchema == "" && *filePath == "" && ccFS.NArg() > 0 {
			*inlineSchema = ccFS.Arg(0)
		}
		schemaStr, err := loadSchemaContent(*inlineSchema, *filePath)
		if err != nil {
			log.Fatal(err)
		}
		hc, baseURL := mustAdminHTTP(httpAddrFlag)
		if err := runCheckCompatibility(hc, baseURL, authToken, args[1], *version, *schemaType, schemaStr, os.Stdout, jsonOutput); err != nil {
			log.Fatal(err)
		}
	default:
		printUsage()
		os.Exit(1)
	}
}

func mustAdminHTTP(addr string) (*http.Client, string) {
	hc, err := newAdminHTTPClient(tlsEnabled, tlsCAFile, tlsServerName)
	if err != nil {
		log.Fatal(err)
	}
	return hc, normalizeHTTPAddr(addr, tlsEnabled)
}

func printUsage() {
	fmt.Println("AeroStream CLI Client")
	fmt.Println("Usage:")
	fmt.Println("  client [--controller <host:port>] [--http <url>] [--tls] [--ca <pem>] [--token <tok>] [--json] <command> [args]")
	fmt.Println("\nCluster & Data Commands:")
	fmt.Println("  metadata                                                   Fetch cluster topology details")
	fmt.Println("  create-topic <topic> <partitions> <replication_factor>     Create a new topic")
	fmt.Println("  produce <topic> <partition> <message>                      Publish a message payload to a partition")
	fmt.Println("  consume <topic> <partition> <offset> [--follow]            Retrieve messages starting from an offset")
	fmt.Println("  consume-group <topic> <group-id> [--follow]                Consume a topic as part of a consumer group")
	fmt.Println("  drain-broker <broker_id> [http_addr]                       Evacuate partitions and safely drain a broker")
	fmt.Println("  leave-controller <node_id> [http_addr]                     Remove a controller node from the Raft voter configuration")
	fmt.Println("  bench [--producers <N>] [--messages <N>] [--size <bytes>]  Run high-concurrency producer benchmark")
	fmt.Println("        [--topic <name>] [--partition <id>]")
	fmt.Println("  integration-test                                           Run comprehensive integration test suite")
	fmt.Println("\nTopic Admin Commands (gRPC):")
	fmt.Println("  delete-topic <topic>                                       Delete a topic")
	fmt.Println("  create-partitions <topic> <new_total> [--validate-only]    Increase partition count for a topic")
	fmt.Println("  describe-configs <topic>                                   Show per-topic configuration overrides")
	fmt.Println("  alter-config <topic> [--set k=v ...] [--delete k ...]      Alter per-topic configuration overrides")
	fmt.Println("               [--replace-all] [--validate-only]")
	fmt.Println("  elect-leaders <topic> <partition> [--unclean]              Trigger preferred or unclean leader election")
	fmt.Println("\nConsumer Group & Lag Commands (REST):")
	fmt.Println("  list-groups                                                List all consumer groups")
	fmt.Println("  describe-lag [group_id]                                    Show consumer group partition lag")
	fmt.Println("\nACL & User Commands (REST):")
	fmt.Println("  list-acls                                                  List all ACL rules")
	fmt.Println("  create-acl --principal <p> --resource-type <T>             Create an ACL rule")
	fmt.Println("             --resource-name <n> --operation <op> [--permission ALLOW|DENY]")
	fmt.Println("  delete-acl <rule_id>                                       Delete an ACL rule by ID")
	fmt.Println("  list-users                                                 List all users")
	fmt.Println("  create-user <username> [--role ADMIN|PRODUCER|CONSUMER|READONLY]")
	fmt.Println("\nSchema Registry Commands (REST):")
	fmt.Println("  list-subjects                                              List registered schema subjects")
	fmt.Println("  get-schema <subject> [version]                             Fetch a schema (default: latest)")
	fmt.Println("  register-schema <subject> [--type AVRO|JSON|PROTOBUF] (--schema <str> | --file <path>)")
	fmt.Println("  check-compatibility <subject> [--version latest|N] [--type ...] (--schema <str> | --file <path>)")
}

func handleDrainBroker(httpAddr, brokerID string) {
	hc, baseURL := mustAdminHTTP(httpAddr)
	if err := runDrainBroker(hc, baseURL, authToken, brokerID, os.Stdout, jsonOutput); err != nil {
		log.Fatal(err)
	}
}

func handleLeaveController(httpAddr, nodeID string) {
	hc, baseURL := mustAdminHTTP(httpAddr)
	if err := runLeaveController(hc, baseURL, authToken, nodeID, os.Stdout, jsonOutput); err != nil {
		log.Fatal(err)
	}
}

func connectController(addr string) pb.DiscoveryServiceClient {
	conn, err := dialControllerGRPC(addr)
	if err != nil {
		log.Fatal(err)
	}
	return pb.NewDiscoveryServiceClient(conn)
}

// dialBroker opens a data-plane connection to a broker, using TLS when enabled
// and performing the AUTH handshake when a token is configured.
func dialBroker(addr string) (net.Conn, error) {
	var conn net.Conn
	var err error
	if tlsEnabled {
		serverName := tlsServerName
		if serverName == "" {
			if host, _, e := net.SplitHostPort(addr); e == nil {
				serverName = host
			}
		}
		tlsCfg := &tls.Config{ServerName: serverName}
		if tlsCAFile != "" {
			pem, e := os.ReadFile(tlsCAFile)
			if e != nil {
				return nil, fmt.Errorf("failed to read CA file: %w", e)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("failed to parse CA file %q", tlsCAFile)
			}
			tlsCfg.RootCAs = pool
		}
		conn, err = tls.Dial("tcp", addr, tlsCfg)
	} else {
		conn, err = net.Dial("tcp", addr)
	}
	if err != nil {
		return nil, err
	}

	if authToken != "" {
		if err := sendAuthHandshake(conn, authToken); err != nil {
			conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

// sendAuthHandshake sends the AUTH frame ([magic][cmd=0][len][token]) and
// verifies the broker's status response.
func sendAuthHandshake(conn net.Conn, token string) error {
	tokenBytes := []byte(token)
	frame := make([]byte, 0, 7+len(tokenBytes))
	frame = append(frame, 0xAE, 0x01, 0) // magic + cmd 0 (AUTH)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(tokenBytes)))
	frame = append(frame, lenBuf[:]...)
	frame = append(frame, tokenBytes...)
	if _, err := conn.Write(frame); err != nil {
		return err
	}

	resp := make([]byte, 3)
	if _, err := io.ReadFull(conn, resp); err != nil {
		return err
	}
	if resp[0] != 0xAE || resp[1] != 0x01 {
		return fmt.Errorf("invalid auth response magic")
	}
	if resp[2] != 0 {
		return fmt.Errorf("data-plane authentication rejected")
	}
	return nil
}

func handleMetadata(addr string) {
	client := connectController(addr)
	resp, err := client.GetMetadata(context.Background(), &pb.MetadataRequest{})
	if err != nil {
		log.Fatalf("Failed to fetch metadata: %v", err)
	}
	if err := writeOutput(os.Stdout, jsonOutput, resp, func(w io.Writer) {
		fmt.Fprintln(w, "--- Active Brokers ---")
		for _, b := range resp.Brokers {
			fmt.Fprintf(w, "Broker ID: %d | Address: %s:%d\n", b.BrokerId, b.Host, b.Port)
		}

		fmt.Fprintln(w, "\n--- Topics & Partitions ---")
		for _, t := range resp.Topics {
			fmt.Fprintf(w, "Topic: %s\n", t.Topic)
			for _, p := range t.Partitions {
				fmt.Fprintf(w, "  └─ Partition %d | Leader: %d | Replicas: %v\n", p.PartitionId, p.LeaderId, p.ReplicaIds)
			}
		}
	}); err != nil {
		log.Fatalf("Failed to write metadata output: %v", err)
	}
}

func handleCreateTopic(addr string, topic string, partitions uint32, repFactor uint32) {
	client := connectController(addr)
	resp, err := client.CreateTopic(context.Background(), &pb.CreateTopicRequest{
		Topic:             topic,
		Partitions:        partitions,
		ReplicationFactor: repFactor,
	})
	if err != nil {
		log.Fatalf("Failed to create topic: %v", err)
	}

	if resp.Success {
		fmt.Println(resp.Message)
	} else {
		fmt.Printf("Error creating topic: %s\n", resp.Message)
	}
}

func getPartitionLeaderAddr(addr string, topic string, partition uint32) (string, error) {
	client := connectController(addr)
	resp, err := client.GetMetadata(context.Background(), &pb.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return "", err
	}

	var leaderID uint32 = 999999
	found := false
	for _, t := range resp.Topics {
		if t.Topic == topic {
			for _, p := range t.Partitions {
				if p.PartitionId == partition {
					leaderID = p.LeaderId
					found = true
					break
				}
			}
		}
	}

	if !found {
		return "", fmt.Errorf("topic/partition not found")
	}

	for _, b := range resp.Brokers {
		if b.BrokerId == leaderID {
			return fmt.Sprintf("%s:%d", b.Host, b.Port), nil
		}
	}

	return "", fmt.Errorf("leader broker info not found in metadata")
}

func handleProduce(controllerAddr string, topic string, partition uint32, message string) {
	brokerAddr, err := getPartitionLeaderAddr(controllerAddr, topic, partition)
	if err != nil {
		log.Fatalf("Failed to find leader for partition: %v", err)
	}

	log.Printf("Connecting to broker leader at %s...", brokerAddr)
	conn, err := dialBroker(brokerAddr)
	if err != nil {
		log.Fatalf("Failed to connect to broker TCP data plane: %v", err)
	}
	defer conn.Close()

	offset, err := sendProduce(conn, topic, partition, message)
	if err != nil {
		log.Fatalf("Produce request failed: %v", err)
	}

	fmt.Printf("Message published successfully! Assigned Offset: %d\n", offset)
}

func sendProduce(conn net.Conn, topic string, partition uint32, message string) (uint64, error) {
	topicBytes := []byte(topic)
	msgBytes := []byte(message)
	bodyLen := 2 + len(topicBytes) + 4 + 4 + len(msgBytes)

	// Header: [magic (2)] [cmd (1)] [body_len (4)]
	header := make([]byte, 7)
	header[0] = 0xAE
	header[1] = 0x01
	header[2] = 1 // Cmd: Produce
	binary.BigEndian.PutUint32(header[3:7], uint32(bodyLen))

	// Body: [topic_len (2)] [topic] [partition (4)] [msg_len (4)] [message]
	body := make([]byte, bodyLen)
	binary.BigEndian.PutUint16(body[0:2], uint16(len(topicBytes)))
	copy(body[2:2+len(topicBytes)], topicBytes)
	offset := 2 + len(topicBytes)
	binary.BigEndian.PutUint32(body[offset:offset+4], partition)
	binary.BigEndian.PutUint32(body[offset+4:offset+8], uint32(len(msgBytes)))
	copy(body[offset+8:], msgBytes)

	if _, err := conn.Write(header); err != nil {
		return 0, err
	}
	if _, err := conn.Write(body); err != nil {
		return 0, err
	}

	// Read Response: [magic (2)] [status (1)] [offset (8)]
	respHeader := make([]byte, 11)
	if _, err := io.ReadFull(conn, respHeader); err != nil {
		return 0, err
	}

	if respHeader[0] != 0xAE || respHeader[1] != 0x01 {
		return 0, fmt.Errorf("invalid response magic")
	}
	if respHeader[2] != 0 {
		return 0, fmt.Errorf("broker error status: %d", respHeader[2])
	}

	return binary.BigEndian.Uint64(respHeader[3:11]), nil
}

func handleConsume(controllerAddr string, topic string, partition uint32, startOffset uint64, follow bool) {
	brokerAddr, err := getPartitionLeaderAddr(controllerAddr, topic, partition)
	if err != nil {
		log.Fatalf("Failed to find leader for partition: %v", err)
	}

	conn, err := dialBroker(brokerAddr)
	if err != nil {
		log.Fatalf("Failed to connect to broker TCP data plane: %v", err)
	}
	defer conn.Close()

	currentOffset := startOffset
	for {
		data, err := sendFetch(conn, topic, partition, currentOffset)
		if err != nil {
			log.Fatalf("Fetch request failed: %v", err)
		}

		if data != nil {
			fmt.Printf("[Offset %d]: %s\n", currentOffset, string(data))
			currentOffset++
			continue
		}

		if !follow {
			break
		}

		// Sleep before checking for new messages
		time.Sleep(500 * time.Millisecond)
	}
}

func sendFetch(conn net.Conn, topic string, partition uint32, startOffset uint64) ([]byte, error) {
	topicBytes := []byte(topic)
	bodyLen := 2 + len(topicBytes) + 4 + 8 + 4

	// Header: [magic (2)] [cmd (1)] [body_len (4)]
	header := make([]byte, 7)
	header[0] = 0xAE
	header[1] = 0x01
	header[2] = 2 // Cmd: Fetch
	binary.BigEndian.PutUint32(header[3:7], uint32(bodyLen))

	// Body: [topic_len (2)] [topic] [partition (4)] [offset (8)] [max_bytes (4)]
	body := make([]byte, bodyLen)
	binary.BigEndian.PutUint16(body[0:2], uint16(len(topicBytes)))
	copy(body[2:2+len(topicBytes)], topicBytes)
	offset := 2 + len(topicBytes)
	binary.BigEndian.PutUint32(body[offset:offset+4], partition)
	binary.BigEndian.PutUint64(body[offset+4:offset+12], startOffset)
	binary.BigEndian.PutUint32(body[offset+12:offset+16], 65536) // maxBytes

	if _, err := conn.Write(header); err != nil {
		return nil, err
	}
	if _, err := conn.Write(body); err != nil {
		return nil, err
	}

	// Read response header: [magic (2)] [status (1)]
	respHeader := make([]byte, 3)
	if _, err := io.ReadFull(conn, respHeader); err != nil {
		return nil, err
	}

	if respHeader[0] != 0xAE || respHeader[1] != 0x01 {
		return nil, fmt.Errorf("invalid response magic")
	}

	status := respHeader[2]
	if status == 1 {
		return nil, nil // No data available
	}
	if status != 2 {
		return nil, fmt.Errorf("broker error status: %d", status)
	}

	// Read data size: [size (4)]
	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, lenBuf); err != nil {
		return nil, err
	}
	dataLen := binary.BigEndian.Uint32(lenBuf)

	payload := make([]byte, dataLen)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, err
	}

	return payload, nil
}

// groupPartitionState tracks the per-partition broker connection and fetch
// cursor for a single consume-group session.
type groupPartitionState struct {
	partition uint32
	conn      net.Conn
	offset    uint64
}

// handleConsumeGroup joins a consumer group, consumes partition messages,
// and periodically commits offsets and heartbeats back to the controller.
func handleConsumeGroup(controllerAddr string, topic string, groupID string, follow bool) {
	client := connectController(controllerAddr)
	ctx := context.Background()

	joinResp, err := client.JoinGroup(ctx, &pb.JoinGroupRequest{
		GroupId: groupID,
		Topics:  []string{topic},
	})
	if err != nil {
		log.Fatalf("Failed to join consumer group: %v", err)
	}

	memberID := joinResp.MemberId
	generationID := joinResp.GenerationId
	fmt.Printf("Joined group %q as member %q (generation %d)\n", groupID, memberID, generationID)

	if len(joinResp.Assignments) == 0 {
		fmt.Println("No partitions assigned to this member.")
		return
	}

	// Resolve broker addresses for the assigned partition leaders.
	meta, err := client.GetMetadata(ctx, &pb.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		log.Fatalf("Failed to fetch metadata: %v", err)
	}
	brokerAddrs := make(map[uint32]string, len(meta.Brokers))
	for _, b := range meta.Brokers {
		brokerAddrs[b.BrokerId] = fmt.Sprintf("%s:%d", b.Host, b.Port)
	}

	// Fetch last-committed offsets for this group/topic so we resume where we
	// left off instead of always starting at 0.
	fetchOffsetsResp, err := client.FetchOffsets(ctx, &pb.FetchOffsetsRequest{
		GroupId: groupID,
		Topics:  []string{topic},
	})
	if err != nil {
		log.Fatalf("Failed to fetch committed offsets: %v", err)
	}
	committed := make(map[uint32]int64, len(fetchOffsetsResp.Offsets))
	for _, o := range fetchOffsetsResp.Offsets {
		committed[o.Partition] = o.Offset
	}

	var states []*groupPartitionState
	for _, a := range joinResp.Assignments {
		addr, ok := brokerAddrs[a.LeaderId]
		if !ok {
			log.Printf("No broker address found for leader %d of partition %d, skipping", a.LeaderId, a.Partition)
			continue
		}

		conn, err := dialBroker(addr)
		if err != nil {
			log.Printf("Failed to connect to broker %s for partition %d: %v", addr, a.Partition, err)
			continue
		}

		startOffset := uint64(0)
		if off, ok := committed[a.Partition]; ok && off >= 0 {
			startOffset = uint64(off)
		}

		fmt.Printf("  -> Partition %d assigned (leader broker %d @ %s), starting at offset %d\n", a.Partition, a.LeaderId, addr, startOffset)
		states = append(states, &groupPartitionState{partition: a.Partition, conn: conn, offset: startOffset})
	}
	defer func() {
		for _, s := range states {
			s.conn.Close()
		}
	}()

	if len(states) == 0 {
		log.Fatalf("No reachable partitions for this member's assignment")
	}

	const heartbeatInterval = 3 * time.Second
	// Send the first heartbeat right away, then on the interval thereafter.
	lastHeartbeat := time.Now().Add(-heartbeatInterval)

	for {
		gotData := false
		for _, s := range states {
			data, err := sendFetch(s.conn, topic, s.partition, s.offset)
			if err != nil {
				log.Printf("Fetch failed on partition %d: %v", s.partition, err)
				continue
			}
			if data == nil {
				continue
			}

			fmt.Printf("[group %s][partition %d][offset %d]: %s\n", groupID, s.partition, s.offset, string(data))
			s.offset++
			gotData = true

			commitResp, err := client.CommitOffsets(ctx, &pb.CommitOffsetsRequest{
				GroupId:      groupID,
				MemberId:     memberID,
				GenerationId: generationID,
				Offsets: []*pb.TopicPartitionOffset{
					{Topic: topic, Partition: s.partition, Offset: int64(s.offset)},
				},
			})
			if err != nil {
				log.Printf("Failed to commit offset for partition %d: %v", s.partition, err)
			} else if !commitResp.Success {
				log.Printf("Controller rejected offset commit for partition %d", s.partition)
			}
		}

		if time.Since(lastHeartbeat) >= heartbeatInterval {
			hbResp, err := client.HeartbeatGroup(ctx, &pb.HeartbeatGroupRequest{
				GroupId:      groupID,
				MemberId:     memberID,
				GenerationId: generationID,
			})
			if err != nil {
				log.Printf("Heartbeat failed: %v", err)
			} else if hbResp.Status != pb.HeartbeatGroupResponse_OK {
				fmt.Printf("Heartbeat status: %s (a rebalance may be required; re-run consume-group to rejoin)\n", hbResp.Status)
			}
			lastHeartbeat = time.Now()
		}

		if !follow {
			break
		}
		if !gotData {
			time.Sleep(500 * time.Millisecond)
		}
	}
}

func handleIntegrationTest(controllerAddr string) {
	fmt.Println("==================================================")
	fmt.Println("   AeroMQ Data Plane Integration Test & Benchmark  ")
	fmt.Println("==================================================")

	topic := fmt.Sprintf("test-integration-%d", time.Now().Unix())
	partition := uint32(0)

	// Step 1: Create Topic with Replication Factor 2
	fmt.Printf("[1/7] Creating topic '%s' with 1 partition and replication factor 2...\n", topic)
	client := connectController(controllerAddr)
	createResp, err := client.CreateTopic(context.Background(), &pb.CreateTopicRequest{
		Topic:             topic,
		Partitions:        1,
		ReplicationFactor: 2,
	})
	if err != nil {
		log.Fatalf("Failed to create topic: %v", err)
	}
	if !createResp.Success {
		log.Fatalf("Topic creation rejected: %s", createResp.Message)
	}
	fmt.Printf("Topic '%s' created: %s\n", topic, createResp.Message)

	// Wait for control plane to assign partitions and brokers to heartbeat/reconcile
	fmt.Println("Waiting 3 seconds for cluster reconciliation...")
	time.Sleep(3 * time.Second)

	// Step 2: Query metadata to identify leader and follower
	fmt.Println("[2/7] Fetching metadata to identify partition leader and follower...")
	meta, err := client.GetMetadata(context.Background(), &pb.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		log.Fatalf("Failed to fetch metadata: %v", err)
	}

	var leaderID, followerID uint32
	var leaderAddr, followerAddr string
	found := false
	for _, t := range meta.Topics {
		if t.Topic == topic {
			for _, p := range t.Partitions {
				if p.PartitionId == partition {
					leaderID = p.LeaderId
					for _, rID := range p.ReplicaIds {
						if rID != leaderID {
							followerID = rID
							break
						}
					}
					found = true
				}
			}
		}
	}
	if !found {
		log.Fatalf("Topic metadata not found")
	}

	for _, b := range meta.Brokers {
		if b.BrokerId == leaderID {
			leaderAddr = fmt.Sprintf("%s:%d", b.Host, b.Port)
		}
		if b.BrokerId == followerID {
			followerAddr = fmt.Sprintf("%s:%d", b.Host, b.Port)
		}
	}
	if leaderAddr == "" || followerAddr == "" {
		log.Fatalf("Could not resolve addresses for leader (%d) and follower (%d)", leaderID, followerID)
	}

	fmt.Printf("Partition 0 -> Leader Broker ID %d (%s) | Follower Broker ID %d (%s)\n", leaderID, leaderAddr, followerID, followerAddr)

	// Step 3: Write 6 messages to trigger segment rollover
	fmt.Println("[3/7] Producing 6 messages to trigger log segment rollover (limit is 5)...")
	leaderConn, err := dialBroker(leaderAddr)
	if err != nil {
		log.Fatalf("Failed to connect to leader: %v", err)
	}

	for i := 0; i < 6; i++ {
		msg := fmt.Sprintf("Message-%d-for-rollover-verification-test", i)
		offset, err := sendProduce(leaderConn, topic, partition, msg)
		if err != nil {
			log.Fatalf("Failed to produce message %d: %v", i, err)
		}
		fmt.Printf("  └─ Produced message %d, assigned offset: %d\n", i, offset)
	}
	leaderConn.Close()

	// Wait for follower replication and rollover
	fmt.Println("Waiting 3 seconds for follower replication and segment rollover...")
	time.Sleep(3 * time.Second)

	// Step 4: Verify Segment Rollover and cold storage directory layout
	fmt.Println("[4/7] Verifying segment rollover and cold storage layout on disk...")
	// We check locally under ./data/broker_<leaderID>/<topic>/partition_0/cold/
	coldLogPath := fmt.Sprintf("./data/cold_storage/broker_%d/%s/partition_%d/00000000000000000000.log", leaderID, topic, partition)
	coldIdxPath := fmt.Sprintf("./data/cold_storage/broker_%d/%s/partition_%d/00000000000000000000.idx", leaderID, topic, partition)
	activeLogPath := fmt.Sprintf("./data/broker_%d/%s/partition_%d/00000000000000000005.log", leaderID, topic, partition)

	if _, err := os.Stat(coldLogPath); os.IsNotExist(err) {
		log.Fatalf("Rolled over log file not found in cold storage at %s", coldLogPath)
	}
	if _, err := os.Stat(coldIdxPath); os.IsNotExist(err) {
		log.Fatalf("Rolled over idx file not found in cold storage at %s", coldIdxPath)
	}
	if _, err := os.Stat(activeLogPath); os.IsNotExist(err) {
		log.Fatalf("New active segment log file not found at %s", activeLogPath)
	}
	fmt.Println("[SUCCESS] Segment rollover and tiered storage layout on disk verified!")

	// Step 5: Verify Tiered Storage Retrieval
	fmt.Println("[5/7] Verifying tiered storage retrieval (fetching offset 0 from cold storage)...")
	leaderConn, err = dialBroker(leaderAddr)
	if err != nil {
		log.Fatalf("Failed to connect to leader: %v", err)
	}
	defer leaderConn.Close()

	data, err := sendFetch(leaderConn, topic, partition, 0)
	if err != nil {
		log.Fatalf("Fetch offset 0 failed: %v", err)
	}
	if string(data) != "Message-0-for-rollover-verification-test" {
		log.Fatalf("Retrieved message mismatch: expected 'Message-0-for-rollover-verification-test', got '%s'", string(data))
	}
	fmt.Printf("[SUCCESS] Tiered storage retrieval verified! Retrieved offset 0: '%s'\n", string(data))

	// Step 6: Verify High-Watermark Blocking
	fmt.Println("[6/7] Verifying High-Watermark blocking...")
	fmt.Printf("Stopping follower Broker ID %d (%s) to halt replica synchronization...\n", followerID, followerAddr)
	
	// Terminate follower broker process
	killCmd := exec.Command("pkill", "-f", fmt.Sprintf("rust-broker --id %d", followerID))
	_ = killCmd.Run()
	time.Sleep(1 * time.Second) // wait for port to be released / socket to close

	// Produce a message (offset 6) to the leader.
	// Since replication factor = 2 and follower is offline, this message cannot be replicated.
	// High-Watermark will not advance.
	fmt.Println("Producing message to leader (assigned offset should be 6)...")
	offset6, err := sendProduce(leaderConn, topic, partition, "Message-6-HW-test")
	if err != nil {
		log.Fatalf("Failed to produce message at offset 6: %v", err)
	}
	fmt.Printf("Produced offset: %d. (Should be 6)\n", offset6)

	// Try to consume offset 6. Since HW hasn't advanced, this consumer fetch must block and return empty
	fmt.Println("Consuming offset 6 (expected to block/wait because HW has not advanced)...")
	startTime := time.Now()
	data6, err := sendFetch(leaderConn, topic, partition, 6)
	if err != nil {
		log.Fatalf("Fetch offset 6 failed: %v", err)
	}
	duration := time.Since(startTime)
	if data6 != nil {
		log.Fatalf("ERROR: Consumer fetched message before it was committed (replicated) to replica! Data: %s", string(data6))
	}
	fmt.Printf("Fetch request blocked for %v and returned empty (correct HW block behavior!)\n", duration)

	// Now start consumer in a background loop waiting for offset 6
	msgChan := make(chan string)
	go func() {
		for {
			conn, err := dialBroker(leaderAddr)
			if err != nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			data, err := sendFetch(conn, topic, partition, 6)
			conn.Close()
			if err == nil && data != nil {
				msgChan <- string(data)
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()

	// Restart Follower broker
	fmt.Printf("Restarting Follower Broker ID %d...\n", followerID)
	followerPort := 9091
	if followerID == 2 {
		followerPort = 9092
	}
	
	logFile, err := os.OpenFile(fmt.Sprintf("broker%d.log", followerID), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		log.Fatalf("Failed to open log file for follower: %v", err)
	}
	defer logFile.Close()

	startCmd := exec.Command("./rust-broker/target/release/rust-broker",
		"--id", fmt.Sprintf("%d", followerID),
		"--host", "127.0.0.1",
		"--data-port", fmt.Sprintf("%d", followerPort),
		"--controller", "http://127.0.0.1:8001",
		"--storage-dir", fmt.Sprintf("./data/broker_%d", followerID),
	)
	startCmd.Stdout = logFile
	startCmd.Stderr = logFile
	err = startCmd.Start()
	if err != nil {
		log.Fatalf("Failed to restart follower broker: %v", err)
	}

	fmt.Println("Waiting for follower to sync and consumer to unblock...")
	select {
	case msg := <-msgChan:
		if msg == "Message-6-HW-test" {
			fmt.Println("[SUCCESS] Consumer unblocked and successfully read committed message!")
		} else {
			log.Fatalf("Consumer read incorrect message: %s", msg)
		}
	case <-time.After(15 * time.Second):
		log.Fatalf("TIMEOUT: Consumer did not receive unblocked message")
	}

	// Step 7: Verify ISR tracking with leader reelection
	fmt.Println("[7/7] Verifying ISR tracking and Leader reelection...")
	fmt.Printf("Stopping Leader Broker ID %d (%s)...\n", leaderID, leaderAddr)
	
	killLeaderCmd := exec.Command("pkill", "-f", fmt.Sprintf("rust-broker --id %d", leaderID))
	_ = killLeaderCmd.Run()

	fmt.Println("Waiting for Go Controller to detect leader failure and elect follower as the new leader (approx 10s)...")
	
	var newLeaderAddr string
	electionSuccess := false
	for i := 0; i < 20; i++ {
		time.Sleep(1 * time.Second)
		meta, err = client.GetMetadata(context.Background(), &pb.MetadataRequest{Topics: []string{topic}})
		if err != nil {
			continue
		}
		var currentLeaderID uint32
		for _, t := range meta.Topics {
			if t.Topic == topic {
				for _, p := range t.Partitions {
					if p.PartitionId == partition {
						currentLeaderID = p.LeaderId
					}
				}
			}
		}
		if currentLeaderID == followerID {
			// Found new leader is the follower!
			for _, b := range meta.Brokers {
				if b.BrokerId == currentLeaderID {
					newLeaderAddr = fmt.Sprintf("%s:%d", b.Host, b.Port)
					electionSuccess = true
					break
				}
			}
			break
		}
	}

	if !electionSuccess {
		log.Fatalf("Failover reelection failed. Follower was not promoted to leader")
	}

	fmt.Printf("New leader elected: Broker ID %d (%s)!\n", followerID, newLeaderAddr)

	// Produce a message to the new leader
	fmt.Println("Producing message to new leader...")
	newLeaderConn, err := dialBroker(newLeaderAddr)
	if err != nil {
		log.Fatalf("Failed to connect to new leader: %v", err)
	}
	defer newLeaderConn.Close()

	offset7, err := sendProduce(newLeaderConn, topic, partition, "Message-7-after-failover")
	if err != nil {
		log.Fatalf("Produce to new leader failed: %v", err)
	}
	fmt.Printf("Message published to new leader successfully! Offset: %d\n", offset7)

	// Consume message from the new leader
	data7, err := sendFetch(newLeaderConn, topic, partition, offset7)
	if err != nil {
		log.Fatalf("Fetch from new leader failed: %v", err)
	}
	if string(data7) != "Message-7-after-failover" {
		log.Fatalf("Data mismatch from new leader: expected 'Message-7-after-failover', got '%s'", string(data7))
	}
	fmt.Printf("Fetched offset %d from new leader successfully: '%s'\n", offset7, string(data7))
	fmt.Println("[SUCCESS] ISR tracking and Leader reelection verified!")

	fmt.Println("\n==================================================")
	fmt.Println("   ALL INTEGRATION TESTS PASSED SUCCESSFULLY!     ")
	fmt.Println("==================================================")
}

// sendProduceBytes writes a produce frame using pre-allocated/raw byte slices
// into a single contiguous buffer to maximize TCP throughput and avoid per-message allocations.
func sendProduceBytes(conn net.Conn, topicBytes []byte, partition uint32, msgBytes []byte) (uint64, error) {
	bodyLen := 2 + len(topicBytes) + 4 + 4 + len(msgBytes)
	packet := make([]byte, 7+bodyLen)

	// Header: [magic (2)] [cmd (1)] [body_len (4)]
	packet[0] = 0xAE
	packet[1] = 0x01
	packet[2] = 1 // Cmd: Produce
	binary.BigEndian.PutUint32(packet[3:7], uint32(bodyLen))

	// Body: [topic_len (2)] [topic] [partition (4)] [msg_len (4)] [message]
	binary.BigEndian.PutUint16(packet[7:9], uint16(len(topicBytes)))
	copy(packet[9:9+len(topicBytes)], topicBytes)
	offset := 9 + len(topicBytes)
	binary.BigEndian.PutUint32(packet[offset:offset+4], partition)
	binary.BigEndian.PutUint32(packet[offset+4:offset+8], uint32(len(msgBytes)))
	copy(packet[offset+8:], msgBytes)

	if _, err := conn.Write(packet); err != nil {
		return 0, err
	}

	respHeader := make([]byte, 11)
	if _, err := io.ReadFull(conn, respHeader); err != nil {
		return 0, err
	}

	if respHeader[0] != 0xAE || respHeader[1] != 0x01 {
		return 0, fmt.Errorf("invalid response magic")
	}
	if respHeader[2] != 0 {
		return 0, fmt.Errorf("broker error status: %d", respHeader[2])
	}

	return binary.BigEndian.Uint64(respHeader[3:11]), nil
}

// ensureTopicExists verifies if the topic & partition exist on the controller.
// If missing, it creates the topic with sensible defaults and waits for partition leader election.
func ensureTopicExists(client pb.DiscoveryServiceClient, topic string, partition uint32) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	meta, err := client.GetMetadata(ctx, &pb.MetadataRequest{Topics: []string{topic}})
	if err == nil {
		for _, t := range meta.Topics {
			if t.Topic == topic {
				for _, p := range t.Partitions {
					if p.PartitionId == partition {
						return nil // Topic and target partition already exist
					}
				}
			}
		}
	}

	// Topic doesn't exist or partition missing; inspect cluster brokers
	allMeta, err := client.GetMetadata(ctx, &pb.MetadataRequest{})
	repFactor := uint32(1)
	if err == nil && len(allMeta.Brokers) >= 2 {
		repFactor = 2
	}

	numPartitions := partition + 1
	if numPartitions < 1 {
		numPartitions = 1
	}

	log.Printf("[Benchmark] Topic %q (partition %d) not found. Auto-creating with %d partition(s) and RF=%d...",
		topic, partition, numPartitions, repFactor)

	createResp, err := client.CreateTopic(ctx, &pb.CreateTopicRequest{
		Topic:             topic,
		Partitions:        numPartitions,
		ReplicationFactor: repFactor,
	})
	if err != nil {
		return fmt.Errorf("failed to create topic: %w", err)
	}
	if !createResp.Success {
		return fmt.Errorf("controller rejected topic creation: %s", createResp.Message)
	}

	log.Printf("[Benchmark] Topic %q created successfully. Waiting for leader assignment...", topic)
	time.Sleep(2 * time.Second)
	return nil
}

// resolveLeaderWithRetry polls metadata until a partition leader is known and healthy.
func resolveLeaderWithRetry(controllerAddr, topic string, partition uint32, maxAttempts int) (string, uint32, error) {
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		client := connectController(controllerAddr)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		meta, err := client.GetMetadata(ctx, &pb.MetadataRequest{Topics: []string{topic}})
		cancel()
		if err == nil {
			var leaderID uint32
			found := false
			for _, t := range meta.Topics {
				if t.Topic == topic {
					for _, p := range t.Partitions {
						if p.PartitionId == partition {
							leaderID = p.LeaderId
							found = true
							break
						}
					}
				}
			}
			if found {
				for _, b := range meta.Brokers {
					if b.BrokerId == leaderID {
						return fmt.Sprintf("%s:%d", b.Host, b.Port), leaderID, nil
					}
				}
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return "", 0, fmt.Errorf("timed out resolving partition leader for %s:%d after %d attempts", topic, partition, maxAttempts)
}

type benchWorkerResult struct {
	successCount int
	failCount    int
	latencies    []time.Duration
}

// handleBenchmark runs a high-concurrency throughput and latency benchmark against the AeroMQ cluster.
func handleBenchmark(controllerAddr string, topic string, partition uint32, producers int, messagesPerProducer int, payloadSize int) {
	if producers <= 0 {
		log.Fatalf("producers must be > 0 (got %d)", producers)
	}
	if messagesPerProducer <= 0 {
		log.Fatalf("messages must be > 0 (got %d)", messagesPerProducer)
	}
	if payloadSize <= 0 {
		log.Fatalf("size must be > 0 (got %d)", payloadSize)
	}

	totalExpected := producers * messagesPerProducer
	totalBytesExpected := float64(totalExpected) * float64(payloadSize)

	fmt.Println("================================================================================")
	fmt.Println("                       AeroMQ High-Concurrency Benchmark                        ")
	fmt.Println("================================================================================")
	fmt.Printf(" Controller Address : %s\n", controllerAddr)
	fmt.Printf(" Target Topic       : %s (Partition %d)\n", topic, partition)
	fmt.Printf(" Concurrency        : %d worker goroutines\n", producers)
	fmt.Printf(" Messages / Worker  : %s msgs (%s total messages)\n", formatInt(messagesPerProducer), formatInt(totalExpected))
	fmt.Printf(" Payload Size       : %s bytes (%.2f KB)\n", formatInt(payloadSize), float64(payloadSize)/1024.0)
	fmt.Printf(" Expected Data      : %.2f MB\n", totalBytesExpected/(1024.0*1024.0))
	fmt.Println("--------------------------------------------------------------------------------")

	client := connectController(controllerAddr)
	if err := ensureTopicExists(client, topic, partition); err != nil {
		log.Fatalf("Failed to ensure topic exists: %v", err)
	}

	leaderAddr, leaderID, err := resolveLeaderWithRetry(controllerAddr, topic, partition, 10)
	if err != nil {
		log.Fatalf("Failed to resolve partition leader: %v", err)
	}
	fmt.Printf(" Partition Leader   : Broker ID %d at %s\n", leaderID, leaderAddr)
	fmt.Printf(" Connecting %d workers to partition leader...\n", producers)

	// Pre-allocate payload
	payload := make([]byte, payloadSize)
	for i := range payload {
		payload[i] = byte('A' + (i % 26))
	}
	topicBytes := []byte(topic)

	var readyWg sync.WaitGroup
	readyWg.Add(producers)
	var doneWg sync.WaitGroup
	doneWg.Add(producers)

	startSignal := make(chan struct{})
	results := make([]benchWorkerResult, producers)

	for p := 0; p < producers; p++ {
		workerID := p
		go func() {
			defer doneWg.Done()

			res := &results[workerID]
			res.latencies = make([]time.Duration, 0, messagesPerProducer)

			conn, err := dialBroker(leaderAddr)
			if err != nil {
				log.Printf("[Worker %d] Initial connection failed: %v", workerID, err)
			}
			defer func() {
				if conn != nil {
					conn.Close()
				}
			}()

			readyWg.Done()
			<-startSignal // Wait for synchronized start

			for i := 0; i < messagesPerProducer; i++ {
				if conn == nil {
					var dialErr error
					conn, dialErr = dialBroker(leaderAddr)
					if dialErr != nil {
						res.failCount++
						continue
					}
				}

				t0 := time.Now()
				_, err := sendProduceBytes(conn, topicBytes, partition, payload)
				dur := time.Since(t0)

				if err != nil {
					res.failCount++
					conn.Close()
					conn = nil
				} else {
					res.successCount++
					res.latencies = append(res.latencies, dur)
				}
			}
		}()
	}

	readyWg.Wait()
	fmt.Println(" All workers established connection. Launching benchmark burst...")

	benchStartTime := time.Now()
	close(startSignal)
	doneWg.Wait()
	totalDuration := time.Since(benchStartTime)

	// Aggregate metrics
	totalSuccess := 0
	totalFailures := 0
	for i := range results {
		totalSuccess += results[i].successCount
		totalFailures += results[i].failCount
	}

	allLatencies := make([]time.Duration, 0, totalSuccess)
	var sumLatency time.Duration
	for i := range results {
		for _, lat := range results[i].latencies {
			allLatencies = append(allLatencies, lat)
			sumLatency += lat
		}
	}
	sort.Slice(allLatencies, func(i, j int) bool {
		return allLatencies[i] < allLatencies[j]
	})

	sec := totalDuration.Seconds()
	if sec <= 0 {
		sec = 0.000001
	}
	msgsPerSec := float64(totalSuccess) / sec
	totalBytesSent := float64(totalSuccess) * float64(payloadSize)
	mbPerSec := (totalBytesSent / (1024.0 * 1024.0)) / sec

	// Latency percentiles
	var minLat, avgLat, maxLat, p50, p95, p99, p999 time.Duration
	if len(allLatencies) > 0 {
		minLat = allLatencies[0]
		maxLat = allLatencies[len(allLatencies)-1]
		avgLat = time.Duration(int64(sumLatency) / int64(len(allLatencies)))

		p50 = calcPercentile(allLatencies, 0.50)
		p95 = calcPercentile(allLatencies, 0.95)
		p99 = calcPercentile(allLatencies, 0.99)
		p999 = calcPercentile(allLatencies, 0.999)
	}

	successRate := 0.0
	if totalExpected > 0 {
		successRate = (float64(totalSuccess) / float64(totalExpected)) * 100.0
	}

	fmt.Println("--------------------------------------------------------------------------------")
	fmt.Println(" BENCHMARK RESULTS")
	fmt.Println("--------------------------------------------------------------------------------")
	fmt.Printf(" Total Duration        : %v\n", totalDuration.Round(time.Millisecond))
	fmt.Printf(" Total Messages Sent   : %s\n", formatInt(totalExpected))
	fmt.Printf(" Successful Writes     : %s (%.2f%%)\n", formatInt(totalSuccess), successRate)
	fmt.Printf(" Failed Writes         : %s\n", formatInt(totalFailures))
	fmt.Printf(" Total Data Transferred : %.2f MB\n", totalBytesSent/(1024.0*1024.0))
	fmt.Println("--------------------------------------------------------------------------------")
	fmt.Println(" THROUGHPUT:")
	fmt.Printf("   Messages / Second   : %s msgs/sec\n", formatFloat(msgsPerSec))
	fmt.Printf("   Data Throughput     : %.2f MB/sec\n", mbPerSec)
	fmt.Println("--------------------------------------------------------------------------------")
	fmt.Println(" LATENCY DISTRIBUTION (Per-Message End-to-End ACK):")
	fmt.Printf("   Min Latency         : %s\n", formatDuration(minLat))
	fmt.Printf("   Avg Latency         : %s\n", formatDuration(avgLat))
	fmt.Printf("   p50 (Median)        : %s\n", formatDuration(p50))
	fmt.Printf("   p95                 : %s\n", formatDuration(p95))
	fmt.Printf("   p99                 : %s\n", formatDuration(p99))
	fmt.Printf("   p99.9               : %s\n", formatDuration(p999))
	fmt.Printf("   Max Latency         : %s\n", formatDuration(maxLat))
	fmt.Println("================================================================================")
}

func calcPercentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)) * p)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func formatDuration(d time.Duration) string {
	if d < time.Microsecond {
		return fmt.Sprintf("%d ns", d.Nanoseconds())
	}
	if d < time.Millisecond {
		return fmt.Sprintf("%.2f µs", float64(d.Nanoseconds())/1000.0)
	}
	return fmt.Sprintf("%.2f ms", float64(d.Nanoseconds())/1000000.0)
}

func formatInt(n int) string {
	return formatNumber(int64(n))
}

func formatNumber(n int64) string {
	in := fmt.Sprintf("%d", n)
	var out []rune
	for i, r := range in {
		if i > 0 && (len(in)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, r)
	}
	return string(out)
}

func formatFloat(f float64) string {
	parts := strings.Split(fmt.Sprintf("%.2f", f), ".")
	intPart := formatNumber(mustParseInt64(parts[0]))
	if len(parts) > 1 {
		return intPart + "." + parts[1]
	}
	return intPart
}

func mustParseInt64(s string) int64 {
	var n int64
	fmt.Sscanf(s, "%d", &n)
	return n
}
