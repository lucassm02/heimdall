//! Optional, operator-invoked local model advice over bounded risk categories.
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Clone, Serialize)]
pub struct AdvisorMetadata {
    pub contract_version: u16,
    pub connector_kind: String,
    pub deterministic_level: String,
    pub capacity: String,
    pub scope: String,
    pub effect: String,
    pub reason_codes: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelOpinion {
    level: String,
    confidence: f64,
    reason_codes: Vec<String>,
}

impl ModelOpinion {
    fn valid(&self) -> bool {
        matches!(
            self.level.as_str(),
            "low" | "medium" | "high" | "unclassified"
        ) && self.confidence.is_finite()
            && (0.0..=1.0).contains(&self.confidence)
            && self.reason_codes.len() <= 5
            && self.reason_codes.iter().all(|code| {
                !code.is_empty()
                    && code.len() <= 64
                    && code
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
            })
    }
}

#[derive(Serialize)]
pub struct Advisory {
    pub status: &'static str,
    pub deterministic_level: String,
    pub model_level: Option<String>,
    pub confidence: Option<f64>,
    pub reason_codes: Vec<String>,
    pub divergent: Option<bool>,
}

fn local_url(raw: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(raw).ok()?;
    if url.scheme() != "http"
        || !matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "::1"))
        || url.port().is_none()
        || url.path() != "/v1/analyze"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    Some(url)
}

pub async fn advise(metadata: AdvisorMetadata) -> Advisory {
    let mut answer = Advisory {
        status: "disabled",
        deterministic_level: metadata.deterministic_level.clone(),
        model_level: None,
        confidence: None,
        reason_codes: Vec::new(),
        divergent: None,
    };
    let Ok(raw_url) = std::env::var("SENTRY_RISK_ADVISOR_URL") else {
        return answer;
    };
    answer.status = "unavailable";
    let Some(url) = local_url(&raw_url) else {
        return answer;
    };
    let Ok(client) = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(2))
        .build()
    else {
        return answer;
    };
    let Ok(mut response) = client.post(url).json(&metadata).send().await else {
        return answer;
    };
    if !response.status().is_success() {
        return answer;
    }
    let mut bytes = Vec::new();
    loop {
        let Ok(chunk) = response.chunk().await else {
            return answer;
        };
        let Some(chunk) = chunk else { break };
        if bytes.len().saturating_add(chunk.len()) > 8192 {
            return answer;
        }
        bytes.extend_from_slice(&chunk);
    }
    let Ok(opinion) = serde_json::from_slice::<ModelOpinion>(&bytes) else {
        return answer;
    };
    if !opinion.valid() {
        return answer;
    }
    answer.status = "ready";
    answer.divergent = Some(opinion.level != metadata.deterministic_level);
    answer.model_level = Some(opinion.level);
    answer.confidence = Some(opinion.confidence);
    answer.reason_codes = opinion.reason_codes;
    answer
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_fixed_loopback_advisor_url_and_bounded_codes_are_accepted() {
        assert!(local_url("http://127.0.0.1:18087/v1/analyze").is_some());
        assert!(local_url("http://example.com:18087/v1/analyze").is_none());
        assert!(local_url("http://127.0.0.1:18087/elsewhere").is_none());
        assert!(local_url("http://127.0.0.1:18087/v1/analyze?secret=1").is_none());
        assert!(ModelOpinion {
            level: "high".into(),
            confidence: 0.5,
            reason_codes: vec!["message_effect".into()]
        }
        .valid());
        assert!(!ModelOpinion {
            level: "safe".into(),
            confidence: 1.0,
            reason_codes: vec![]
        }
        .valid());
    }
}
