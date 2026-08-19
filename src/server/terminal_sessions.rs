use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

use crate::protocol::TerminalSessionCloseCode;
use sha2::{Digest, Sha256};

const MIN_LEASE: Duration = Duration::from_secs(10);
const MAX_LEASE: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone)]
struct ControllerClaim {
    client_id: u64,
    controller_id: Option<String>,
    claim_token: u64,
    controller_generation: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
struct SessionLease {
    duration: Duration,
    deadline: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ControlClaimOutcome {
    Granted {
        claim_token: u64,
    },
    Replaced {
        client_id: u64,
        code: TerminalSessionCloseCode,
        structured: bool,
        claim_token: u64,
    },
    Denied {
        client_id: u64,
        same_identity: bool,
    },
}

#[derive(Default)]
pub(crate) struct TerminalSessions {
    claims: HashMap<String, ControllerClaim>,
    leases: HashMap<u64, SessionLease>,
    deadlines: BTreeSet<(Instant, u64)>,
    last_transitions: HashMap<String, TerminalSessionCloseCode>,
    next_claim_token: u64,
}

impl TerminalSessions {
    pub(crate) fn claim_control(
        &mut self,
        terminal_id: &str,
        client_id: u64,
        controller_id: Option<String>,
        replace_claim_token: Option<u64>,
        controller_generation: Option<u64>,
        takeover: bool,
    ) -> ControlClaimOutcome {
        let controller_generation = controller_generation.filter(|generation| *generation > 0);
        let Some(existing) = self.claims.get(terminal_id) else {
            let claim_token = self.allocate_claim_token();
            self.claims.insert(
                terminal_id.to_owned(),
                ControllerClaim {
                    client_id,
                    controller_id,
                    claim_token,
                    controller_generation,
                },
            );
            return ControlClaimOutcome::Granted { claim_token };
        };
        if existing.client_id == client_id {
            return ControlClaimOutcome::Granted {
                claim_token: existing.claim_token,
            };
        }
        let same_identity = existing.controller_id.is_some()
            && controller_id.is_some()
            && existing.controller_id == controller_id;
        let expected_claim_matches = replace_claim_token == Some(existing.claim_token);
        let generation_advances = match (controller_generation, existing.controller_generation) {
            (Some(candidate), Some(existing)) => candidate > existing,
            (Some(_), None) => true,
            _ => false,
        };
        if (!same_identity || (!expected_claim_matches && !generation_advances)) && !takeover {
            return ControlClaimOutcome::Denied {
                client_id: existing.client_id,
                same_identity,
            };
        }
        let replaced = existing.client_id;
        let structured = existing.controller_id.is_some() || self.leases.contains_key(&replaced);
        let code = if same_identity {
            TerminalSessionCloseCode::ReplacedStaleConnection
        } else {
            TerminalSessionCloseCode::TakenOver
        };
        let claim_token = self.allocate_claim_token();
        self.claims.insert(
            terminal_id.to_owned(),
            ControllerClaim {
                client_id,
                controller_id,
                claim_token,
                controller_generation,
            },
        );
        self.last_transitions.insert(terminal_id.to_owned(), code);
        ControlClaimOutcome::Replaced {
            client_id: replaced,
            code,
            structured,
            claim_token,
        }
    }

    pub(crate) fn install_lease(
        &mut self,
        client_id: u64,
        requested_ms: Option<u64>,
        now: Instant,
    ) -> Option<u64> {
        let requested = Duration::from_millis(requested_ms?);
        let duration = requested.clamp(MIN_LEASE, MAX_LEASE);
        self.replace_lease(
            client_id,
            SessionLease {
                duration,
                deadline: now + duration,
            },
        );
        Some(duration.as_millis() as u64)
    }

    pub(crate) fn renew(&mut self, client_id: u64, now: Instant) -> bool {
        let Some(current) = self.leases.get(&client_id).copied() else {
            return false;
        };
        self.replace_lease(
            client_id,
            SessionLease {
                duration: current.duration,
                deadline: now + current.duration,
            },
        );
        true
    }

    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|(deadline, _)| *deadline)
    }

    #[cfg(test)]
    pub(crate) fn owner(&self, terminal_id: &str) -> Option<u64> {
        self.claims.get(terminal_id).map(|claim| claim.client_id)
    }

    pub(crate) fn has_controller(&self, terminal_id: &str) -> bool {
        self.claims.contains_key(terminal_id)
    }

    pub(crate) fn is_structured_client(&self, client_id: u64) -> bool {
        self.leases.contains_key(&client_id)
            || self
                .claims
                .values()
                .any(|claim| claim.client_id == client_id && claim.controller_id.is_some())
    }

    pub(crate) fn controller_id_hash(&self, terminal_id: &str) -> Option<String> {
        let controller_id = self.claims.get(terminal_id)?.controller_id.as_ref()?;
        let digest = Sha256::digest(controller_id.as_bytes());
        Some(format!("{:x}", digest)[..12].to_owned())
    }

    pub(crate) fn lease_details(&self, client_id: u64, now: Instant) -> Option<(u64, u64)> {
        let lease = self.leases.get(&client_id)?;
        Some((
            lease.duration.as_millis() as u64,
            lease.deadline.saturating_duration_since(now).as_millis() as u64,
        ))
    }

    pub(crate) fn last_transition_code(&self, terminal_id: &str) -> Option<String> {
        self.last_transitions
            .get(terminal_id)
            .map(|code| close_code_name(*code).to_owned())
    }

    pub(crate) fn expire_due(&mut self, now: Instant) -> Vec<u64> {
        let mut expired = Vec::new();
        while let Some((deadline, client_id)) = self.deadlines.first().copied() {
            if deadline > now {
                break;
            }
            self.deadlines.remove(&(deadline, client_id));
            self.leases.remove(&client_id);
            expired.push(client_id);
        }
        expired
    }

    pub(crate) fn remove_client(
        &mut self,
        client_id: u64,
        transition: Option<TerminalSessionCloseCode>,
    ) {
        if let Some(lease) = self.leases.remove(&client_id) {
            self.deadlines.remove(&(lease.deadline, client_id));
        }
        let released: Vec<String> = self
            .claims
            .iter()
            .filter(|(_, claim)| claim.client_id == client_id)
            .map(|(terminal_id, _)| terminal_id.clone())
            .collect();
        self.claims.retain(|_, claim| claim.client_id != client_id);
        for terminal_id in released {
            self.last_transitions.insert(
                terminal_id,
                transition.unwrap_or(TerminalSessionCloseCode::Detached),
            );
        }
    }

    #[cfg(test)]
    fn deadline_count(&self) -> usize {
        self.deadlines.len()
    }

    fn replace_lease(&mut self, client_id: u64, lease: SessionLease) {
        if let Some(previous) = self.leases.insert(client_id, lease) {
            self.deadlines.remove(&(previous.deadline, client_id));
        }
        self.deadlines.insert((lease.deadline, client_id));
    }

    fn allocate_claim_token(&mut self) -> u64 {
        self.next_claim_token = self.next_claim_token.wrapping_add(1).max(1);
        self.next_claim_token
    }
}

fn close_code_name(code: TerminalSessionCloseCode) -> &'static str {
    match code {
        TerminalSessionCloseCode::OwnedByOther => "owned_by_other",
        TerminalSessionCloseCode::TakenOver => "taken_over",
        TerminalSessionCloseCode::ReplacedStaleConnection => "replaced_stale_connection",
        TerminalSessionCloseCode::LeaseExpired => "lease_expired",
        TerminalSessionCloseCode::Detached => "detached",
        TerminalSessionCloseCode::TerminalGone => "terminal_gone",
        TerminalSessionCloseCode::HelperHeartbeatExpired => "helper_heartbeat_expired",
        TerminalSessionCloseCode::HelperStdinClosed => "helper_stdin_closed",
        TerminalSessionCloseCode::HelperOutputStalled => "helper_output_stalled",
        TerminalSessionCloseCode::ClaimTokenMismatch => "claim_token_mismatch",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_identity_replaces_stale_but_different_identity_is_denied() {
        let mut sessions = TerminalSessions::default();
        assert_eq!(
            sessions.claim_control("term", 1, Some("mirror-a".into()), None, Some(1), false),
            ControlClaimOutcome::Granted { claim_token: 1 }
        );
        assert_eq!(
            sessions.claim_control("term", 2, Some("mirror-b".into()), None, Some(1), false),
            ControlClaimOutcome::Denied {
                client_id: 1,
                same_identity: false,
            }
        );
        assert_eq!(
            sessions.claim_control("term", 3, Some("mirror-a".into()), Some(1), Some(2), false),
            ControlClaimOutcome::Replaced {
                client_id: 1,
                code: TerminalSessionCloseCode::ReplacedStaleConnection,
                structured: true,
                claim_token: 2,
            }
        );
    }

    #[test]
    fn delayed_same_identity_attempt_cannot_fence_the_newer_winner() {
        let mut sessions = TerminalSessions::default();
        assert_eq!(
            sessions.claim_control("term", 1, Some("mirror-a".into()), None, Some(1), false),
            ControlClaimOutcome::Granted { claim_token: 1 }
        );
        assert!(matches!(
            sessions.claim_control("term", 2, Some("mirror-a".into()), Some(1), Some(2), false),
            ControlClaimOutcome::Replaced {
                client_id: 1,
                claim_token: 2,
                ..
            }
        ));
        assert_eq!(
            sessions.claim_control("term", 3, Some("mirror-a".into()), Some(1), Some(1), false),
            ControlClaimOutcome::Denied {
                client_id: 2,
                same_identity: true,
            }
        );
        sessions.remove_client(3, None);
        assert_eq!(sessions.owner("term"), Some(2));
    }

    #[test]
    fn newer_generation_recovers_when_the_previous_ready_token_was_lost() {
        let mut sessions = TerminalSessions::default();
        assert_eq!(
            sessions.claim_control("term", 1, Some("mirror-a".into()), None, Some(1), false),
            ControlClaimOutcome::Granted { claim_token: 1 }
        );
        assert!(matches!(
            sessions.claim_control("term", 2, Some("mirror-a".into()), Some(1), Some(2), false,),
            ControlClaimOutcome::Replaced { claim_token: 2, .. }
        ));
        assert!(matches!(
            sessions.claim_control("term", 3, Some("mirror-a".into()), Some(1), Some(3), false,),
            ControlClaimOutcome::Replaced {
                client_id: 2,
                claim_token: 3,
                ..
            }
        ));
        assert_eq!(sessions.owner("term"), Some(3));
    }

    #[test]
    fn lease_deadline_index_stays_bounded_under_frequent_renewal() {
        let now = Instant::now();
        let mut sessions = TerminalSessions::default();
        assert_eq!(sessions.install_lease(7, Some(1), now), Some(10_000));
        for offset in 1..=10_000 {
            assert!(sessions.renew(7, now + Duration::from_millis(offset)));
        }
        assert_eq!(sessions.deadline_count(), 1);
        assert!(sessions
            .expire_due(now + Duration::from_secs(19))
            .is_empty());
        assert_eq!(sessions.expire_due(now + Duration::from_secs(21)), vec![7]);
    }

    #[test]
    fn lease_clamps_both_bounds_and_renewal_only_moves_the_sending_client() {
        let now = Instant::now();
        let mut sessions = TerminalSessions::default();
        assert_eq!(sessions.install_lease(1, Some(1), now), Some(10_000));
        assert_eq!(
            sessions.install_lease(2, Some(10 * 60 * 1_000), now),
            Some(300_000)
        );
        sessions.remove_client(2, None);
        assert_eq!(sessions.install_lease(2, Some(10_000), now), Some(10_000));
        assert!(sessions.renew(1, now + Duration::from_secs(9)));
        assert_eq!(sessions.expire_due(now + Duration::from_secs(11)), vec![2]);
        assert!(sessions
            .lease_details(1, now + Duration::from_secs(11))
            .is_some());
    }

    #[test]
    #[ignore = "manual terminal-session deadline scaling benchmark"]
    fn lease_deadline_scaling_benchmark() {
        const RENEWALS: usize = 200_000;
        for clients in [1_u64, 15] {
            let base = Instant::now();
            let mut sessions = TerminalSessions::default();
            for client_id in 1..=clients {
                sessions.install_lease(client_id, Some(20_000), base);
            }
            let started = Instant::now();
            for renewal in 0..RENEWALS {
                let client_id = renewal as u64 % clients + 1;
                let now = base + Duration::from_nanos(renewal as u64);
                assert!(sessions.renew(client_id, now));
                assert!(sessions.next_deadline().is_some());
            }
            let elapsed = started.elapsed();
            assert_eq!(sessions.deadline_count(), clients as usize);
            assert_eq!(
                sessions.expire_due(base + Duration::from_secs(21)).len(),
                clients as usize
            );
            println!(
                "clients={clients} renewals={RENEWALS} elapsed_ns={} ns_per_renewal={}",
                elapsed.as_nanos(),
                elapsed.as_nanos() / RENEWALS as u128
            );
        }
    }
}
