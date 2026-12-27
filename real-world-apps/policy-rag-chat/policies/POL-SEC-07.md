# POL-SEC-07 · Access to production systems

Owner: Security Architecture
Updated: 2026-08-20

Production AWS/GCP access is break-glass only via CyberArk, time-boxed to 4 hours, with dual approval (manager + on-call security). Personal devices are never enrolled for production. SSH keys on laptops are forbidden; use short-lived certificates. All production actions are logged to the SIEM for 365 days. Contractors need a named Northline sponsor and expire automatically at contract end.
