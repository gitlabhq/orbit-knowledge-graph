//! The single claims-conversion seam between orbit-server and orbit-billing.
//!
//! Converts `auth::Claims` into `BillingInputs` and `QuotaCheckInputs`.
//! Billing-related call sites use these conversions rather than mapping
//! claims into the billing input structs themselves.
//!
//! This file, the orbit-billing crate, and the extended hook points form
//! the SOX billing surface defined in ADR 020:
//! `docs/pages/engineering/adr/020_billing_sox_scope.md`.
use orbit_billing::{BillingInputs, QuotaCheckInputs};

use crate::auth::Claims;

pub fn billing_inputs(claims: &Claims, coding_agent: Option<String>) -> BillingInputs {
    BillingInputs {
        realm: claims.realm.clone(),
        user_id: claims.user_id as i64,
        source_type: <&str>::from(claims.source_type).to_string(),
        organization_id: claims.organization_id.map(|id| id as i64),
        instance_id: claims.instance_id.clone(),
        unique_instance_id: claims.unique_instance_id.clone(),
        instance_version: claims.instance_version.clone(),
        global_user_id: claims.global_user_id.clone(),
        host_name: claims.host_name.clone(),
        root_namespace_id: claims.root_namespace_id,
        billing_entity_type: claims.billing_entity_type.clone(),
        billing_entity_id: claims.billing_entity_id,
        deployment_type: claims.deployment_type.clone(),
        is_gitlab_team_member: claims.is_gitlab_team_member,
        orbit_quota_exempt: claims.orbit_quota_exempt,
        coding_agent,
        has_license_checksum: claims.license_checksum.is_some(),
    }
}

impl From<&Claims> for QuotaCheckInputs {
    fn from(c: &Claims) -> Self {
        Self {
            source_type: <&str>::from(c.source_type).to_string(),
            user_id: c.user_id as i64,
            realm: c.realm.clone(),
            global_user_id: c.global_user_id.clone(),
            root_namespace_id: c.root_namespace_id,
            billing_entity_type: c.billing_entity_type.clone(),
            billing_entity_id: c.billing_entity_id,
            instance_id: c.instance_id.clone(),
            unique_instance_id: c.unique_instance_id.clone(),
            instance_version: c.instance_version.clone(),
            license_checksum: c.license_checksum.clone(),
            is_gitlab_team_member: c.is_gitlab_team_member.unwrap_or(false),
            orbit_quota_exempt: c.orbit_quota_exempt.unwrap_or(false),
            subject_type: c.user_type.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn claims_with_quota_exempt(orbit_quota_exempt: Option<bool>) -> Claims {
        let mut json = json!({
            "sub": "u",
            "iss": "gitlab",
            "aud": "gitlab-knowledge-graph",
            "iat": 0,
            "exp": 0,
            "user_id": 1,
            "username": "u",
            "source_type": "mcp",
        });
        if let Some(exempt) = orbit_quota_exempt {
            json["orbit_quota_exempt"] = json!(exempt);
        }
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn orbit_quota_exempt_claim_reaches_quota_and_billing_inputs() {
        for (claim, quota_exempt) in [(Some(true), true), (Some(false), false), (None, false)] {
            let claims = claims_with_quota_exempt(claim);

            assert_eq!(
                QuotaCheckInputs::from(&claims).orbit_quota_exempt,
                quota_exempt,
                "claim {claim:?}"
            );
            assert_eq!(
                billing_inputs(&claims, None).orbit_quota_exempt,
                claim,
                "claim {claim:?}"
            );
        }
    }

    #[test]
    fn billing_entity_pair_reaches_quota_and_billing_inputs() {
        let mut json = json!({
            "sub": "u",
            "iss": "gitlab",
            "aud": "gitlab-knowledge-graph",
            "iat": 0,
            "exp": 0,
            "user_id": 1,
            "username": "u",
            "source_type": "mcp",
            "root_namespace_id": 9970,
            "billing_entity_type": "top_level_group",
            "billing_entity_id": 42,
        });
        let claims: Claims = serde_json::from_value(json.clone()).unwrap();
        let quota = QuotaCheckInputs::from(&claims);
        let billing = billing_inputs(&claims, None);

        assert_eq!(
            quota.billing_entity_type.as_deref(),
            Some("top_level_group")
        );
        assert_eq!(quota.billing_entity_id, Some(42));
        assert_eq!(
            billing.billing_entity_type.as_deref(),
            Some("top_level_group")
        );
        assert_eq!(billing.billing_entity_id, Some(42));

        json.as_object_mut().unwrap().remove("billing_entity_type");
        json.as_object_mut().unwrap().remove("billing_entity_id");
        let absent: Claims = serde_json::from_value(json).unwrap();
        assert_eq!(QuotaCheckInputs::from(&absent).billing_entity_type, None);
        assert_eq!(QuotaCheckInputs::from(&absent).billing_entity_id, None);
        assert_eq!(billing_inputs(&absent, None).billing_entity_type, None);
        assert_eq!(billing_inputs(&absent, None).billing_entity_id, None);
    }

    #[test]
    fn user_type_claim_reaches_quota_inputs_as_subject_type() {
        let mut json = json!({
            "sub": "u",
            "iss": "gitlab",
            "aud": "gitlab-knowledge-graph",
            "iat": 0,
            "exp": 0,
            "user_id": 1,
            "username": "u",
            "source_type": "mcp",
            "user_type": "service_account",
        });
        let claims: Claims = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(
            QuotaCheckInputs::from(&claims).subject_type.as_deref(),
            Some("service_account")
        );

        json.as_object_mut().unwrap().remove("user_type");
        let absent: Claims = serde_json::from_value(json).unwrap();
        assert_eq!(QuotaCheckInputs::from(&absent).subject_type, None);
    }
}
