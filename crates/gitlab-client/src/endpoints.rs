pub(crate) const ORBIT_BASE_PATH: &str = "api/v4/internal/orbit";

pub(crate) fn project_info(base_url: &str, project_id: i64) -> String {
    format!("{base_url}/{ORBIT_BASE_PATH}/project/{project_id}/info")
}

pub(crate) fn cloud_connector_token(base_url: &str) -> String {
    format!("{base_url}/{ORBIT_BASE_PATH}/cloud_connector_token")
}

pub(crate) fn instance(base_url: &str) -> String {
    format!("{base_url}/{ORBIT_BASE_PATH}/instance")
}

pub(crate) fn download_archive(base_url: &str, project_id: i64) -> String {
    format!("{base_url}/{ORBIT_BASE_PATH}/project/{project_id}/repository/archive")
}

pub(crate) fn changed_paths(base_url: &str, project_id: i64) -> String {
    format!("{base_url}/{ORBIT_BASE_PATH}/project/{project_id}/repository/changed_paths")
}

pub(crate) fn list_blobs(base_url: &str, project_id: i64) -> String {
    format!("{base_url}/{ORBIT_BASE_PATH}/project/{project_id}/repository/list_blobs")
}

pub(crate) fn list_merge_request_diff_files(
    base_url: &str,
    project_id: i64,
    diff_id: i64,
) -> String {
    format!("{base_url}/{ORBIT_BASE_PATH}/project/{project_id}/merge_request_diffs/{diff_id}")
}

pub(crate) fn get_merge_request_raw_diff(base_url: &str, project_id: i64, diff_id: i64) -> String {
    format!(
        "{base_url}/{ORBIT_BASE_PATH}/project/{project_id}/merge_request_diffs/{diff_id}/raw_diffs"
    )
}

pub(crate) fn get_merge_request_raw_diff_by_iid(
    base_url: &str,
    project_id: i64,
    merge_request_iid: i64,
) -> String {
    format!(
        "{base_url}/{ORBIT_BASE_PATH}/project/{project_id}/merge_requests/{merge_request_iid}/raw_diffs"
    )
}
