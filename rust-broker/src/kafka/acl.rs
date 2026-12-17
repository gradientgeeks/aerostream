//! Broker-side Kafka ACL store, authorizer, and wire-protocol handlers.
//!
//! Supports:
//! - ApiKey 29: DescribeAcls (v0-v3, flexible >= v2)
//! - ApiKey 30: CreateAcls   (v0-v3, flexible >= v2)
//! - ApiKey 31: DeleteAcls   (v0-v3, flexible >= v2)
//!
//! Authorization follows Apache Kafka's StandardAuthorizer semantics:
//! 1. Super-users bypass all ACL checks.
//! 2. Explicit DENY rules always win over ALLOW rules.
//! 3. Matching ALLOW rule grants access.
//! 4. If no ACL matches and `allow_everyone_if_no_acl_found` is true (and no ACL exists
//!    for the resource at all), access is granted; otherwise default-deny.

use std::collections::BTreeMap;
use std::sync::{OnceLock, RwLock};

use serde::{Deserialize, Serialize};

use crate::config::BrokerConfig;
use crate::kafka::codec::{Rd, Wr};

pub const API_KEY_DESCRIBE_ACLS: i16 = 29;
pub const API_KEY_CREATE_ACLS: i16 = 30;
pub const API_KEY_DELETE_ACLS: i16 = 31;

pub const ACL_API_VERSIONS: [(i16, i16, i16); 3] = [
    (API_KEY_DESCRIBE_ACLS, 0, 3),
    (API_KEY_CREATE_ACLS, 0, 3),
    (API_KEY_DELETE_ACLS, 0, 3),
];

pub const CLUSTER_RESOURCE_NAME: &str = "kafka-cluster";

// Kafka error codes
pub const ERR_NONE: i16 = 0;
pub const ERR_TOPIC_AUTHORIZATION_FAILED: i16 = 29;
pub const ERR_GROUP_AUTHORIZATION_FAILED: i16 = 30;
pub const ERR_CLUSTER_AUTHORIZATION_FAILED: i16 = 31;
pub const ERR_INVALID_REQUEST: i16 = 42;
pub const ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED: i16 = 53;

// ---------------------------------------------------------------------------
// Kafka ACL Enums
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(i8)]
pub enum ResourceType {
    Unknown = 0,
    Any = 1,
    Topic = 2,
    Group = 3,
    Cluster = 4,
    TransactionalId = 5,
    DelegationToken = 6,
}

impl ResourceType {
    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => Self::Any,
            2 => Self::Topic,
            3 => Self::Group,
            4 => Self::Cluster,
            5 => Self::TransactionalId,
            6 => Self::DelegationToken,
            _ => Self::Unknown,
        }
    }

    pub fn as_i8(self) -> i8 {
        self as i8
    }

    pub fn is_concrete(self) -> bool {
        matches!(
            self,
            Self::Topic | Self::Group | Self::Cluster | Self::TransactionalId | Self::DelegationToken
        )
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "topic" => Some(Self::Topic),
            "group" => Some(Self::Group),
            "cluster" => Some(Self::Cluster),
            "transactional_id" | "transactionalid" => Some(Self::TransactionalId),
            "delegation_token" | "delegationtoken" => Some(Self::DelegationToken),
            "any" => Some(Self::Any),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(i8)]
pub enum PatternType {
    Unknown = 0,
    Any = 1,
    Match = 2,
    Literal = 3,
    Prefixed = 4,
}

impl PatternType {
    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => Self::Any,
            2 => Self::Match,
            3 => Self::Literal,
            4 => Self::Prefixed,
            _ => Self::Unknown,
        }
    }

    pub fn as_i8(self) -> i8 {
        self as i8
    }

    pub fn is_concrete(self) -> bool {
        matches!(self, Self::Literal | Self::Prefixed)
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "literal" => Some(Self::Literal),
            "prefixed" => Some(Self::Prefixed),
            "any" => Some(Self::Any),
            "match" => Some(Self::Match),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(i8)]
pub enum AclOperation {
    Unknown = 0,
    Any = 1,
    All = 2,
    Read = 3,
    Write = 4,
    Create = 5,
    Delete = 6,
    Alter = 7,
    Describe = 8,
    ClusterAction = 9,
    DescribeConfigs = 10,
    AlterConfigs = 11,
    IdempotentWrite = 12,
}

impl AclOperation {
    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => Self::Any,
            2 => Self::All,
            3 => Self::Read,
            4 => Self::Write,
            5 => Self::Create,
            6 => Self::Delete,
            7 => Self::Alter,
            8 => Self::Describe,
            9 => Self::ClusterAction,
            10 => Self::DescribeConfigs,
            11 => Self::AlterConfigs,
            12 => Self::IdempotentWrite,
            _ => Self::Unknown,
        }
    }

    pub fn as_i8(self) -> i8 {
        self as i8
    }

    pub fn is_concrete(self) -> bool {
        !matches!(self, Self::Unknown | Self::Any)
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "all" => Some(Self::All),
            "read" => Some(Self::Read),
            "write" => Some(Self::Write),
            "create" => Some(Self::Create),
            "delete" => Some(Self::Delete),
            "alter" => Some(Self::Alter),
            "describe" => Some(Self::Describe),
            "cluster_action" | "clusteraction" => Some(Self::ClusterAction),
            "describe_configs" | "describeconfigs" => Some(Self::DescribeConfigs),
            "alter_configs" | "alterconfigs" => Some(Self::AlterConfigs),
            "idempotent_write" | "idempotentwrite" => Some(Self::IdempotentWrite),
            "any" => Some(Self::Any),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(i8)]
pub enum AclPermissionType {
    Unknown = 0,
    Any = 1,
    Deny = 2,
    Allow = 3,
}

impl AclPermissionType {
    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => Self::Any,
            2 => Self::Deny,
            3 => Self::Allow,
            _ => Self::Unknown,
        }
    }

    pub fn as_i8(self) -> i8 {
        self as i8
    }

    pub fn is_concrete(self) -> bool {
        matches!(self, Self::Deny | Self::Allow)
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "allow" => Some(Self::Allow),
            "deny" => Some(Self::Deny),
            "any" => Some(Self::Any),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Config Entry (for TOML `[[auth.acls]]`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AclConfigEntry {
    pub resource_type: String,
    pub resource_name: String,
    pub pattern_type: String,
    pub principal: String,
    pub host: String,
    pub operation: String,
    pub permission_type: String,
}

impl Default for AclConfigEntry {
    fn default() -> Self {
        Self {
            resource_type: "topic".to_string(),
            resource_name: "*".to_string(),
            pattern_type: "literal".to_string(),
            principal: "User:*".to_string(),
            host: "*".to_string(),
            operation: "all".to_string(),
            permission_type: "allow".to_string(),
        }
    }
}

impl AclConfigEntry {
    pub fn to_binding(&self) -> Result<AclBinding, String> {
        let resource_type = ResourceType::parse_str(&self.resource_type)
            .filter(|t| t.is_concrete())
            .ok_or_else(|| format!("Invalid ACL resource_type '{}'", self.resource_type))?;
        let pattern_type = PatternType::parse_str(&self.pattern_type)
            .filter(|p| p.is_concrete())
            .ok_or_else(|| format!("Invalid ACL pattern_type '{}'", self.pattern_type))?;
        let operation = AclOperation::parse_str(&self.operation)
            .filter(|o| o.is_concrete())
            .ok_or_else(|| format!("Invalid ACL operation '{}'", self.operation))?;
        let permission_type = AclPermissionType::parse_str(&self.permission_type)
            .filter(|p| p.is_concrete())
            .ok_or_else(|| format!("Invalid ACL permission_type '{}'", self.permission_type))?;
        let binding = AclBinding {
            resource_type,
            resource_name: self.resource_name.clone(),
            pattern_type,
            principal: normalize_principal(&self.principal),
            host: self.host.clone(),
            operation,
            permission_type,
        };
        binding.validate()?;
        Ok(binding)
    }
}

// ---------------------------------------------------------------------------
// ACL Binding & Filter
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AclBinding {
    pub resource_type: ResourceType,
    pub resource_name: String,
    pub pattern_type: PatternType,
    pub principal: String,
    pub host: String,
    pub operation: AclOperation,
    pub permission_type: AclPermissionType,
}

impl AclBinding {
    pub fn validate(&self) -> Result<(), String> {
        if !self.resource_type.is_concrete() {
            return Err(format!("Invalid resource type: {:?}", self.resource_type));
        }
        if self.resource_name.is_empty() {
            return Err("Resource name must not be empty".to_string());
        }
        if !self.pattern_type.is_concrete() {
            return Err(format!("Invalid pattern type: {:?}", self.pattern_type));
        }
        if self.principal.is_empty() {
            return Err("Principal must not be empty".to_string());
        }
        if self.host.is_empty() {
            return Err("Host must not be empty".to_string());
        }
        if !self.operation.is_concrete() {
            return Err(format!("Invalid operation: {:?}", self.operation));
        }
        if !self.permission_type.is_concrete() {
            return Err(format!("Invalid permission type: {:?}", self.permission_type));
        }
        Ok(())
    }

    /// True if this ACL rule's resource pattern covers `(resource_type, resource_name)`.
    pub fn matches_resource(&self, resource_type: ResourceType, resource_name: &str) -> bool {
        if self.resource_type != resource_type {
            return false;
        }
        match self.pattern_type {
            PatternType::Literal => self.resource_name == "*" || self.resource_name == resource_name,
            PatternType::Prefixed => resource_name.starts_with(&self.resource_name),
            _ => false,
        }
    }

    fn matches_principal(&self, normalized_principal: &str) -> bool {
        self.principal == "User:*" || self.principal == "*" || self.principal == normalized_principal
    }

    fn matches_host(&self, host: &str) -> bool {
        self.host == "*" || host == "*" || self.host == host
    }

    fn matches_operation(&self, requested: AclOperation) -> bool {
        if self.operation == AclOperation::All || self.operation == requested {
            return true;
        }
        // Standard Kafka implicit permissions:
        // Read, Write, Delete, or Alter implies Describe; AlterConfigs implies DescribeConfigs.
        if requested == AclOperation::Describe {
            return matches!(
                self.operation,
                AclOperation::Read | AclOperation::Write | AclOperation::Delete | AclOperation::Alter
            );
        }
        if requested == AclOperation::DescribeConfigs && self.operation == AclOperation::AlterConfigs {
            return true;
        }
        false
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclFilter {
    pub resource_type: ResourceType,
    pub resource_name: Option<String>,
    pub pattern_type: PatternType,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: AclOperation,
    pub permission_type: AclPermissionType,
}

impl AclFilter {
    pub fn matches(&self, acl: &AclBinding) -> bool {
        if self.resource_type != ResourceType::Any && self.resource_type != acl.resource_type {
            return false;
        }
        match self.pattern_type {
            PatternType::Any => {
                if let Some(ref name) = self.resource_name {
                    if acl.resource_name != *name {
                        return false;
                    }
                }
            }
            PatternType::Match => {
                if let Some(ref name) = self.resource_name {
                    if !acl.matches_resource(acl.resource_type, name) {
                        return false;
                    }
                }
            }
            PatternType::Literal | PatternType::Prefixed => {
                if acl.pattern_type != self.pattern_type {
                    return false;
                }
                if let Some(ref name) = self.resource_name {
                    if acl.resource_name != *name {
                        return false;
                    }
                }
            }
            PatternType::Unknown => return false,
        }
        if let Some(ref p) = self.principal {
            if acl.principal != *p {
                return false;
            }
        }
        if let Some(ref h) = self.host {
            if acl.host != *h {
                return false;
            }
        }
        if self.operation != AclOperation::Any && self.operation != acl.operation {
            return false;
        }
        if self.permission_type != AclPermissionType::Any
            && self.permission_type != acl.permission_type
        {
            return false;
        }
        true
    }
}

pub fn normalize_principal(principal: &str) -> String {
    if principal.contains(':') {
        principal.to_string()
    } else {
        format!("User:{principal}")
    }
}

pub fn is_super_user(cfg: &BrokerConfig, principal: &str) -> bool {
    let norm = normalize_principal(principal);
    cfg.auth.super_users.iter().any(|su| {
        let su_norm = normalize_principal(su);
        su == principal || su_norm == norm
    })
}

// ---------------------------------------------------------------------------
// Thread-safe Broker ACL Store
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct AclStore {
    bindings: RwLock<Vec<AclBinding>>,
}

impl AclStore {
    pub fn new() -> Self {
        Self {
            bindings: RwLock::new(Vec::new()),
        }
    }

    pub fn load_from_config(&self, cfg: &BrokerConfig) {
        let mut parsed = Vec::new();
        for entry in &cfg.auth.acls {
            match entry.to_binding() {
                Ok(b) => {
                    if !parsed.contains(&b) {
                        parsed.push(b);
                    }
                }
                Err(e) => {
                    tracing::warn!("[AeroMQ ACL] Ignoring invalid config ACL entry: {}", e);
                }
            }
        }
        *self.bindings.write().unwrap() = parsed;
    }

    pub fn add(&self, binding: AclBinding) -> Result<(), (i16, String)> {
        if let Err(msg) = binding.validate() {
            return Err((ERR_INVALID_REQUEST, msg));
        }
        let mut guard = self.bindings.write().unwrap();
        if !guard.contains(&binding) {
            guard.push(binding);
        }
        Ok(())
    }

    pub fn describe(&self, filter: &AclFilter) -> Vec<AclBinding> {
        let guard = self.bindings.read().unwrap();
        guard.iter().filter(|b| filter.matches(b)).cloned().collect()
    }

    pub fn delete(&self, filter: &AclFilter) -> Vec<AclBinding> {
        let mut guard = self.bindings.write().unwrap();
        let mut removed = Vec::new();
        let mut kept = Vec::with_capacity(guard.len());
        for b in guard.drain(..) {
            if filter.matches(&b) {
                removed.push(b);
            } else {
                kept.push(b);
            }
        }
        *guard = kept;
        removed
    }

    pub fn clear(&self) {
        self.bindings.write().unwrap().clear();
    }

    pub fn len(&self) -> usize {
        self.bindings.read().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.bindings.read().unwrap().is_empty()
    }

    /// Evaluate whether `principal` from `host` is authorized to perform `operation` on
    /// `(resource_type, resource_name)`.
    ///
    /// When `cfg.auth.acl_enabled` is `false`, always returns `true`.
    pub fn authorize(
        &self,
        cfg: &BrokerConfig,
        principal: &str,
        host: &str,
        resource_type: ResourceType,
        resource_name: &str,
        operation: AclOperation,
    ) -> bool {
        if !cfg.auth.acl_enabled {
            return true;
        }
        if is_super_user(cfg, principal) {
            return true;
        }
        let norm_principal = normalize_principal(principal);
        let guard = self.bindings.read().unwrap();

        let mut any_resource_acl = false;
        let mut allowed = false;

        for acl in guard.iter() {
            if !acl.matches_resource(resource_type, resource_name) {
                continue;
            }
            any_resource_acl = true;
            if !acl.matches_principal(&norm_principal)
                || !acl.matches_host(host)
                || !acl.matches_operation(operation)
            {
                continue;
            }
            match acl.permission_type {
                AclPermissionType::Deny => return false, // Explicit deny always wins
                AclPermissionType::Allow => allowed = true,
                _ => {}
            }
        }

        if allowed {
            return true;
        }
        if !any_resource_acl && cfg.auth.allow_everyone_if_no_acl_found {
            return true;
        }
        false
    }
}

/// Process-global ACL store.
pub fn store() -> &'static AclStore {
    static STORE: OnceLock<AclStore> = OnceLock::new();
    STORE.get_or_init(AclStore::new)
}

/// Convenience helper checking authorization against the process-global ACL store.
pub fn authorize(
    cfg: &BrokerConfig,
    principal: &str,
    host: &str,
    resource_type: ResourceType,
    resource_name: &str,
    operation: AclOperation,
) -> bool {
    store().authorize(cfg, principal, host, resource_type, resource_name, operation)
}

/// Serializes tests that mutate the process-global ACL store.
#[cfg(test)]
pub static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

// ---------------------------------------------------------------------------
// Kafka Wire Protocol Handlers (ApiKeys 29, 30, 31)
// ---------------------------------------------------------------------------

fn frame(corr: i32, flex: bool, body: Vec<u8>) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.extend_from_slice(&corr.to_be_bytes());
    if flex {
        out.push(0); // ResponseHeader v1 tagged fields
    }
    out.extend_from_slice(&body);
    out
}

pub fn handle_acl_frame(
    api_key: i16,
    version: i16,
    correlation_id: i32,
    body: &[u8],
    cfg: &BrokerConfig,
    principal: &str,
    host: &str,
) -> Result<Vec<u8>, String> {
    handle_acl_frame_with_store(api_key, version, correlation_id, body, cfg, principal, host, store())
}

pub fn handle_acl_frame_with_store(
    api_key: i16,
    version: i16,
    correlation_id: i32,
    body: &[u8],
    cfg: &BrokerConfig,
    principal: &str,
    host: &str,
    acl_store: &AclStore,
) -> Result<Vec<u8>, String> {
    if !(0..=3).contains(&version) {
        return Err(format!("unsupported version {version} for ACL api {api_key}"));
    }
    let flex = version >= 2;
    let mut rd = Rd::new(body, flex);
    rd.tagged()?;

    let resp_body = match api_key {
        API_KEY_DESCRIBE_ACLS => {
            handle_describe_acls(version, &mut rd, cfg, principal, host, acl_store)?
        }
        API_KEY_CREATE_ACLS => {
            handle_create_acls(version, &mut rd, cfg, principal, host, acl_store)?
        }
        API_KEY_DELETE_ACLS => {
            handle_delete_acls(version, &mut rd, cfg, principal, host, acl_store)?
        }
        _ => return Err(format!("unsupported ACL api key {api_key}")),
    };

    Ok(frame(correlation_id, flex, resp_body))
}

fn handle_describe_acls(
    version: i16,
    rd: &mut Rd<'_>,
    cfg: &BrokerConfig,
    principal: &str,
    host: &str,
    acl_store: &AclStore,
) -> Result<Vec<u8>, String> {
    let resource_type = ResourceType::from_i8(rd.i8()?);
    let resource_name = rd.nstr()?;
    let pattern_type = if version >= 1 {
        PatternType::from_i8(rd.i8()?)
    } else {
        PatternType::Literal
    };
    let principal_filter = rd.nstr()?;
    let host_filter = rd.nstr()?;
    let operation = AclOperation::from_i8(rd.i8()?);
    let permission_type = AclPermissionType::from_i8(rd.i8()?);
    rd.tagged()?;

    let mut w = Wr::new(rd.flex);
    w.i32(0); // throttle_time_ms

    if !acl_store.authorize(
        cfg,
        principal,
        host,
        ResourceType::Cluster,
        CLUSTER_RESOURCE_NAME,
        AclOperation::Describe,
    ) {
        w.i16(ERR_CLUSTER_AUTHORIZATION_FAILED);
        w.nstr(Some("Cluster authorization failed for DescribeAcls"));
        w.arr(0);
        w.tagged();
        return Ok(w.finish());
    }

    if resource_type == ResourceType::Unknown
        || pattern_type == PatternType::Unknown
        || operation == AclOperation::Unknown
        || permission_type == AclPermissionType::Unknown
    {
        w.i16(ERR_INVALID_REQUEST);
        w.nstr(Some("Invalid ACL filter field (UNKNOWN)"));
        w.arr(0);
        w.tagged();
        return Ok(w.finish());
    }

    let filter = AclFilter {
        resource_type,
        resource_name,
        pattern_type,
        principal: principal_filter,
        host: host_filter,
        operation,
        permission_type,
    };

    let matched = acl_store.describe(&filter);

    // Group matching ACLs by (resource_type, resource_name, pattern_type) per Kafka wire spec.
    let mut grouped: BTreeMap<(ResourceType, String, PatternType), Vec<AclBinding>> = BTreeMap::new();
    for b in matched {
        grouped
            .entry((b.resource_type, b.resource_name.clone(), b.pattern_type))
            .or_default()
            .push(b);
    }

    w.i16(ERR_NONE);
    w.nstr(None);
    w.arr(grouped.len());
    for ((rt, rn, pt), acls) in grouped {
        w.i8(rt.as_i8());
        w.str(&rn);
        if version >= 1 {
            w.i8(pt.as_i8());
        }
        w.arr(acls.len());
        for a in acls {
            w.str(&a.principal);
            w.str(&a.host);
            w.i8(a.operation.as_i8());
            w.i8(a.permission_type.as_i8());
            w.tagged();
        }
        w.tagged();
    }
    w.tagged();
    Ok(w.finish())
}

fn handle_create_acls(
    version: i16,
    rd: &mut Rd<'_>,
    cfg: &BrokerConfig,
    principal: &str,
    host: &str,
    acl_store: &AclStore,
) -> Result<Vec<u8>, String> {
    let count = rd.arr()?;
    let mut creations = Vec::with_capacity(count);
    for _ in 0..count {
        let resource_type = ResourceType::from_i8(rd.i8()?);
        let resource_name = rd.str()?;
        let pattern_type = if version >= 1 {
            PatternType::from_i8(rd.i8()?)
        } else {
            PatternType::Literal
        };
        let acl_principal = rd.str()?;
        let acl_host = rd.str()?;
        let operation = AclOperation::from_i8(rd.i8()?);
        let permission_type = AclPermissionType::from_i8(rd.i8()?);
        rd.tagged()?;
        creations.push(AclBinding {
            resource_type,
            resource_name,
            pattern_type,
            principal: acl_principal,
            host: acl_host,
            operation,
            permission_type,
        });
    }
    rd.tagged()?;

    let authorized = acl_store.authorize(
        cfg,
        principal,
        host,
        ResourceType::Cluster,
        CLUSTER_RESOURCE_NAME,
        AclOperation::Alter,
    );

    let mut w = Wr::new(rd.flex);
    w.i32(0); // throttle_time_ms
    w.arr(creations.len());
    for binding in creations {
        if !authorized {
            w.i16(ERR_CLUSTER_AUTHORIZATION_FAILED);
            w.nstr(Some("Cluster authorization failed for CreateAcls"));
        } else {
            match acl_store.add(binding) {
                Ok(()) => {
                    w.i16(ERR_NONE);
                    w.nstr(None);
                }
                Err((code, msg)) => {
                    w.i16(code);
                    w.nstr(Some(&msg));
                }
            }
        }
        w.tagged();
    }
    w.tagged();
    Ok(w.finish())
}

fn handle_delete_acls(
    version: i16,
    rd: &mut Rd<'_>,
    cfg: &BrokerConfig,
    principal: &str,
    host: &str,
    acl_store: &AclStore,
) -> Result<Vec<u8>, String> {
    let count = rd.arr()?;
    let mut filters = Vec::with_capacity(count);
    for _ in 0..count {
        let resource_type = ResourceType::from_i8(rd.i8()?);
        let resource_name = rd.nstr()?;
        let pattern_type = if version >= 1 {
            PatternType::from_i8(rd.i8()?)
        } else {
            PatternType::Literal
        };
        let principal_filter = rd.nstr()?;
        let host_filter = rd.nstr()?;
        let operation = AclOperation::from_i8(rd.i8()?);
        let permission_type = AclPermissionType::from_i8(rd.i8()?);
        rd.tagged()?;
        filters.push(AclFilter {
            resource_type,
            resource_name,
            pattern_type,
            principal: principal_filter,
            host: host_filter,
            operation,
            permission_type,
        });
    }
    rd.tagged()?;

    let authorized = acl_store.authorize(
        cfg,
        principal,
        host,
        ResourceType::Cluster,
        CLUSTER_RESOURCE_NAME,
        AclOperation::Alter,
    );

    let mut w = Wr::new(rd.flex);
    w.i32(0); // throttle_time_ms
    w.arr(filters.len());
    for filter in filters {
        if !authorized {
            w.i16(ERR_CLUSTER_AUTHORIZATION_FAILED);
            w.nstr(Some("Cluster authorization failed for DeleteAcls"));
            w.arr(0);
            w.tagged();
            continue;
        }
        if filter.resource_type == ResourceType::Unknown
            || filter.pattern_type == PatternType::Unknown
            || filter.operation == AclOperation::Unknown
            || filter.permission_type == AclPermissionType::Unknown
        {
            w.i16(ERR_INVALID_REQUEST);
            w.nstr(Some("Invalid ACL delete filter field (UNKNOWN)"));
            w.arr(0);
            w.tagged();
            continue;
        }
        let removed = acl_store.delete(&filter);
        w.i16(ERR_NONE);
        w.nstr(None);
        w.arr(removed.len());
        for b in removed {
            w.i16(ERR_NONE);
            w.nstr(None);
            w.i8(b.resource_type.as_i8());
            w.str(&b.resource_name);
            if version >= 1 {
                w.i8(b.pattern_type.as_i8());
            }
            w.str(&b.principal);
            w.str(&b.host);
            w.i8(b.operation.as_i8());
            w.i8(b.permission_type.as_i8());
            w.tagged();
        }
        w.tagged();
    }
    w.tagged();
    Ok(w.finish())
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn acl_cfg() -> BrokerConfig {
        let mut cfg = BrokerConfig::default();
        cfg.auth.acl_enabled = true;
        cfg
    }

    fn binding(
        rt: ResourceType,
        rn: &str,
        pt: PatternType,
        principal: &str,
        host: &str,
        op: AclOperation,
        perm: AclPermissionType,
    ) -> AclBinding {
        AclBinding {
            resource_type: rt,
            resource_name: rn.to_string(),
            pattern_type: pt,
            principal: principal.to_string(),
            host: host.to_string(),
            operation: op,
            permission_type: perm,
        }
    }

    #[test]
    fn acl_disabled_allows_everything() {
        let cfg = BrokerConfig::default();
        let st = AclStore::new();
        assert!(st.authorize(&cfg, "anyone", "10.0.0.1", ResourceType::Topic, "orders", AclOperation::Write));
    }

    #[test]
    fn default_deny_and_explicit_allow_and_deny_precedence() {
        let cfg = acl_cfg();
        let st = AclStore::new();

        // Default deny when no ACLs exist
        assert!(!st.authorize(&cfg, "alice", "10.0.0.1", ResourceType::Topic, "orders", AclOperation::Write));

        // Grant alice Write on topic "orders"
        st.add(binding(
            ResourceType::Topic,
            "orders",
            PatternType::Literal,
            "User:alice",
            "*",
            AclOperation::Write,
            AclPermissionType::Allow,
        ))
        .unwrap();

        assert!(st.authorize(&cfg, "alice", "10.0.0.1", ResourceType::Topic, "orders", AclOperation::Write));
        // Write implies Describe
        assert!(st.authorize(&cfg, "alice", "10.0.0.1", ResourceType::Topic, "orders", AclOperation::Describe));
        // Write does NOT imply Read
        assert!(!st.authorize(&cfg, "alice", "10.0.0.1", ResourceType::Topic, "orders", AclOperation::Read));
        // Other users still denied
        assert!(!st.authorize(&cfg, "bob", "10.0.0.1", ResourceType::Topic, "orders", AclOperation::Write));

        // Explicit DENY overrides ALLOW
        st.add(binding(
            ResourceType::Topic,
            "orders",
            PatternType::Literal,
            "User:alice",
            "10.0.0.99",
            AclOperation::Write,
            AclPermissionType::Deny,
        ))
        .unwrap();
        assert!(!st.authorize(&cfg, "alice", "10.0.0.99", ResourceType::Topic, "orders", AclOperation::Write));
        assert!(st.authorize(&cfg, "alice", "10.0.0.1", ResourceType::Topic, "orders", AclOperation::Write));
    }

    #[test]
    fn prefixed_and_wildcard_and_super_users() {
        let mut cfg = acl_cfg();
        cfg.auth.super_users = vec!["admin".to_string()];
        let st = AclStore::new();

        // Super user bypasses all ACLs
        assert!(st.authorize(&cfg, "admin", "127.0.0.1", ResourceType::Topic, "secret", AclOperation::Delete));

        // Prefixed ACL
        st.add(binding(
            ResourceType::Topic,
            "app.",
            PatternType::Prefixed,
            "User:svc",
            "*",
            AclOperation::Read,
            AclPermissionType::Allow,
        ))
        .unwrap();

        assert!(st.authorize(&cfg, "svc", "127.0.0.1", ResourceType::Topic, "app.events", AclOperation::Read));
        assert!(!st.authorize(&cfg, "svc", "127.0.0.1", ResourceType::Topic, "other.events", AclOperation::Read));
    }

    #[test]
    fn allow_everyone_if_no_acl_found_behavior() {
        let mut cfg = acl_cfg();
        cfg.auth.allow_everyone_if_no_acl_found = true;
        let st = AclStore::new();

        // No ACLs for "open-topic" -> allowed
        assert!(st.authorize(&cfg, "bob", "127.0.0.1", ResourceType::Topic, "open-topic", AclOperation::Read));

        // Once an ACL exists on "restricted", bob is denied
        st.add(binding(
            ResourceType::Topic,
            "restricted",
            PatternType::Literal,
            "User:alice",
            "*",
            AclOperation::Read,
            AclPermissionType::Allow,
        ))
        .unwrap();
        assert!(st.authorize(&cfg, "alice", "127.0.0.1", ResourceType::Topic, "restricted", AclOperation::Read));
        assert!(!st.authorize(&cfg, "bob", "127.0.0.1", ResourceType::Topic, "restricted", AclOperation::Read));
    }

    #[test]
    fn wire_create_describe_delete_acls_roundtrip_all_versions() {
        for version in 0..=3i16 {
            let flex = version >= 2;
            let cfg = BrokerConfig::default(); // acl_enabled = false so management ops succeed directly
            let st = AclStore::new();

            // 1. CreateAcls
            let mut cw = Wr::new(flex);
            cw.tagged(); // request header v2 tagged fields
            cw.arr(1);
            cw.i8(ResourceType::Topic.as_i8());
            cw.str("payments");
            if version >= 1 {
                cw.i8(PatternType::Literal.as_i8());
            }
            cw.str("User:alice");
            cw.str("*");
            cw.i8(AclOperation::Write.as_i8());
            cw.i8(AclPermissionType::Allow.as_i8());
            cw.tagged();
            cw.tagged();

            let resp = handle_acl_frame_with_store(
                API_KEY_CREATE_ACLS,
                version,
                10,
                &cw.finish(),
                &cfg,
                "admin",
                "127.0.0.1",
                &st,
            )
            .unwrap();

            let mut rd = Rd::new(&resp, flex);
            assert_eq!(rd.i32().unwrap(), 10); // correlation_id
            rd.tagged().unwrap(); // response header v1 tagged fields
            assert_eq!(rd.i32().unwrap(), 0); // throttle
            assert_eq!(rd.arr().unwrap(), 1);
            assert_eq!(rd.i16().unwrap(), ERR_NONE);
            assert_eq!(rd.nstr().unwrap(), None);
            rd.tagged().unwrap();
            rd.tagged().unwrap();
            assert_eq!(rd.remaining(), 0, "CreateAcls v{version} trailing bytes");

            // 2. DescribeAcls
            let mut dw = Wr::new(flex);
            dw.tagged();
            dw.i8(ResourceType::Topic.as_i8());
            dw.nstr(Some("payments"));
            if version >= 1 {
                dw.i8(PatternType::Any.as_i8());
            }
            dw.nstr(None);
            dw.nstr(None);
            dw.i8(AclOperation::Any.as_i8());
            dw.i8(AclPermissionType::Any.as_i8());
            dw.tagged();

            let resp = handle_acl_frame_with_store(
                API_KEY_DESCRIBE_ACLS,
                version,
                11,
                &dw.finish(),
                &cfg,
                "admin",
                "127.0.0.1",
                &st,
            )
            .unwrap();

            let mut rd = Rd::new(&resp, flex);
            assert_eq!(rd.i32().unwrap(), 11);
            rd.tagged().unwrap();
            assert_eq!(rd.i32().unwrap(), 0);
            assert_eq!(rd.i16().unwrap(), ERR_NONE);
            assert_eq!(rd.nstr().unwrap(), None);
            assert_eq!(rd.arr().unwrap(), 1);
            assert_eq!(rd.i8().unwrap(), ResourceType::Topic.as_i8());
            assert_eq!(rd.str().unwrap(), "payments");
            if version >= 1 {
                assert_eq!(rd.i8().unwrap(), PatternType::Literal.as_i8());
            }
            assert_eq!(rd.arr().unwrap(), 1);
            assert_eq!(rd.str().unwrap(), "User:alice");
            assert_eq!(rd.str().unwrap(), "*");
            assert_eq!(rd.i8().unwrap(), AclOperation::Write.as_i8());
            assert_eq!(rd.i8().unwrap(), AclPermissionType::Allow.as_i8());
            rd.tagged().unwrap();
            rd.tagged().unwrap();
            rd.tagged().unwrap();
            assert_eq!(rd.remaining(), 0, "DescribeAcls v{version} trailing bytes");

            // 3. DeleteAcls
            let mut delw = Wr::new(flex);
            delw.tagged();
            delw.arr(1);
            delw.i8(ResourceType::Topic.as_i8());
            delw.nstr(Some("payments"));
            if version >= 1 {
                delw.i8(PatternType::Literal.as_i8());
            }
            delw.nstr(Some("User:alice"));
            delw.nstr(None);
            delw.i8(AclOperation::Any.as_i8());
            delw.i8(AclPermissionType::Any.as_i8());
            delw.tagged();
            delw.tagged();

            let resp = handle_acl_frame_with_store(
                API_KEY_DELETE_ACLS,
                version,
                12,
                &delw.finish(),
                &cfg,
                "admin",
                "127.0.0.1",
                &st,
            )
            .unwrap();

            let mut rd = Rd::new(&resp, flex);
            assert_eq!(rd.i32().unwrap(), 12);
            rd.tagged().unwrap();
            assert_eq!(rd.i32().unwrap(), 0);
            assert_eq!(rd.arr().unwrap(), 1);
            assert_eq!(rd.i16().unwrap(), ERR_NONE);
            assert_eq!(rd.nstr().unwrap(), None);
            assert_eq!(rd.arr().unwrap(), 1);
            assert_eq!(rd.i16().unwrap(), ERR_NONE);
            assert_eq!(rd.nstr().unwrap(), None);
            assert_eq!(rd.i8().unwrap(), ResourceType::Topic.as_i8());
            assert_eq!(rd.str().unwrap(), "payments");
            if version >= 1 {
                assert_eq!(rd.i8().unwrap(), PatternType::Literal.as_i8());
            }
            assert_eq!(rd.str().unwrap(), "User:alice");
            assert_eq!(rd.str().unwrap(), "*");
            assert_eq!(rd.i8().unwrap(), AclOperation::Write.as_i8());
            assert_eq!(rd.i8().unwrap(), AclPermissionType::Allow.as_i8());
            rd.tagged().unwrap();
            rd.tagged().unwrap();
            rd.tagged().unwrap();
            assert_eq!(rd.remaining(), 0, "DeleteAcls v{version} trailing bytes");
            assert!(st.is_empty());
        }
    }

    #[test]
    fn wire_acl_apis_enforce_cluster_authorization() {
        let mut cfg = acl_cfg();
        cfg.auth.super_users = vec!["admin".to_string()];
        let st = AclStore::new();

        // Non-admin user tries CreateAcls -> CLUSTER_AUTHORIZATION_FAILED (31)
        let mut cw = Wr::new(true);
        cw.tagged();
        cw.arr(1);
        cw.i8(ResourceType::Topic.as_i8());
        cw.str("t1");
        cw.i8(PatternType::Literal.as_i8());
        cw.str("User:bob");
        cw.str("*");
        cw.i8(AclOperation::Write.as_i8());
        cw.i8(AclPermissionType::Allow.as_i8());
        cw.tagged();
        cw.tagged();

        let resp = handle_acl_frame_with_store(
            API_KEY_CREATE_ACLS,
            2,
            20,
            &cw.finish(),
            &cfg,
            "bob",
            "127.0.0.1",
            &st,
        )
        .unwrap();

        let mut rd = Rd::new(&resp, true);
        assert_eq!(rd.i32().unwrap(), 20);
        rd.tagged().unwrap();
        assert_eq!(rd.i32().unwrap(), 0);
        assert_eq!(rd.arr().unwrap(), 1);
        assert_eq!(rd.i16().unwrap(), ERR_CLUSTER_AUTHORIZATION_FAILED);
        assert!(st.is_empty());

        // Non-admin user tries DescribeAcls -> CLUSTER_AUTHORIZATION_FAILED (31)
        let mut dw = Wr::new(true);
        dw.tagged();
        dw.i8(ResourceType::Any.as_i8());
        dw.nstr(None);
        dw.i8(PatternType::Any.as_i8());
        dw.nstr(None);
        dw.nstr(None);
        dw.i8(AclOperation::Any.as_i8());
        dw.i8(AclPermissionType::Any.as_i8());
        dw.tagged();

        let resp = handle_acl_frame_with_store(
            API_KEY_DESCRIBE_ACLS,
            2,
            21,
            &dw.finish(),
            &cfg,
            "bob",
            "127.0.0.1",
            &st,
        )
        .unwrap();

        let mut rd = Rd::new(&resp, true);
        assert_eq!(rd.i32().unwrap(), 21);
        rd.tagged().unwrap();
        assert_eq!(rd.i32().unwrap(), 0);
        assert_eq!(rd.i16().unwrap(), ERR_CLUSTER_AUTHORIZATION_FAILED);
    }
}
