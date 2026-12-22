use crate::dcps::infrastructure::qos_policy::PropertyQosPolicy;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BindPort {
    Formula,
    Ephemeral,
    DialOnly,
    Fixed(u16),
}

pub(crate) fn bind_port_from_property(
    property: &PropertyQosPolicy,
    key: &str,
) -> Result<BindPort, String> {
    let Some(raw) = property.find_property(key) else {
        return Ok(BindPort::Formula);
    };

    match raw.trim().parse::<i32>() {
        Ok(0) => Ok(BindPort::Ephemeral),
        Ok(-1) => Ok(BindPort::DialOnly),
        Ok(port @ 1..=65535) => Ok(BindPort::Fixed(port as u16)),
        _ => Err(format!(
            "invalid {key} value '{raw}': use -1 (no listener), 0 (OS-picked port) or 1-65535"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dcps::infrastructure::qos_policy::PROP_TCP_BIND_PORT;
    use crate::rtps::transport::quic::quic_properties::PROP_QUIC_BIND_PORT;

    fn parsed(key: &str, value: &str) -> Result<BindPort, String> {
        let mut property = PropertyQosPolicy::default();
        property.add_property(key, value, false);
        bind_port_from_property(&property, key)
    }

    #[test]
    fn an_unset_bind_port_takes_the_domain_formula_port() {
        let property = PropertyQosPolicy::default();
        assert_eq!(bind_port_from_property(&property, PROP_TCP_BIND_PORT), Ok(BindPort::Formula));
    }

    #[test]
    fn zero_lets_the_os_pick_the_port() {
        assert_eq!(parsed(PROP_TCP_BIND_PORT, "0"), Ok(BindPort::Ephemeral));
    }

    #[test]
    fn minus_one_runs_no_listener() {
        assert_eq!(parsed(PROP_TCP_BIND_PORT, "-1"), Ok(BindPort::DialOnly));
    }

    #[test]
    fn a_port_in_range_is_fixed() {
        assert_eq!(parsed(PROP_TCP_BIND_PORT, "1"), Ok(BindPort::Fixed(1)));
        assert_eq!(parsed(PROP_TCP_BIND_PORT, "65535"), Ok(BindPort::Fixed(65535)));
        assert_eq!(parsed(PROP_TCP_BIND_PORT, " 7400 "), Ok(BindPort::Fixed(7400)));
    }

    #[test]
    fn any_other_value_is_refused_with_the_key_and_the_value() {
        for bad in ["65536", "-2", "abc", ""] {
            let error = parsed(PROP_TCP_BIND_PORT, bad).expect_err(bad);
            assert!(error.contains(PROP_TCP_BIND_PORT), "{bad}: {error}");
            assert!(error.contains(&format!("'{bad}'")), "{bad}: {error}");
        }
    }

    #[test]
    fn quic_reads_its_own_key_by_the_same_rule() {
        assert_eq!(parsed(PROP_QUIC_BIND_PORT, "-1"), Ok(BindPort::DialOnly));
        let error = parsed(PROP_QUIC_BIND_PORT, "70000").expect_err("out of range");
        assert!(error.contains(PROP_QUIC_BIND_PORT), "{error}");
    }
}
