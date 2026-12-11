use secrecy::SecretString;

#[derive(Clone, Debug)]
pub struct QuotaCheckInputs {
    pub source_type: String,
    pub user_id: i64,
    pub realm: Option<String>,
    pub global_user_id: Option<String>,
    pub root_namespace_id: Option<i64>,
    pub billing_entity_type: Option<String>,
    pub billing_entity_id: Option<i64>,
    pub instance_id: Option<String>,
    pub unique_instance_id: Option<String>,
    pub instance_version: Option<String>,
    pub license_checksum: Option<SecretString>,
    pub is_gitlab_team_member: bool,
    pub orbit_quota_exempt: bool,
    /// The caller's GitLab user type (`human`, `service_account`, ...), sent to
    /// CustomersDot as `subject_type` like Duo Agent Platform sends it.
    pub subject_type: Option<String>,
}
