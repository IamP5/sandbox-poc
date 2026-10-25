"""Renders each egress profile's deploy pieces from `aidlc.contracts.EGRESS`, so pools, NetworkPolicies and
proxy ports cannot drift from the table: the Pool's name and pod label, and the pool's NetworkPolicy.
The egress-proxy's listeners come from `aidlc.egress_proxy.listeners`.
"""
from __future__ import annotations

from aidlc.contracts import EGRESS, EgressProfile

SANDBOX_NAMESPACE = "aidlc-os-sandboxes"
SYSTEM_NAMESPACE = "aidlc-system"
EGRESS_LABEL = "aidlc.io/egress"
GIT_SERVER_PORT = 8080
GATEWAY_PORT = 8080
INGEST_PORT = 8081  # dispatch-api
BROKER_PORT = 8083


def pool_meta(profile: EgressProfile) -> dict:
    """The Pool's name and the label its pods carry, which selects the NetworkPolicy."""
    return {"name": EGRESS[profile].pool, "namespace": SANDBOX_NAMESPACE, "labels": {EGRESS_LABEL: profile.value}}


def _system(app: str, port: int) -> dict:
    return {
        "to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": SYSTEM_NAMESPACE}},
                "podSelector": {"matchLabels": {"app": app}}}],
        "ports": [{"protocol": "TCP", "port": port}],
    }


def network_policy(profile: EgressProfile) -> dict:
    """DNS, git-server and ingest always; llm-gateway, the profile's own proxy port and credential-broker
    only where its rule says so. Nothing else leaves the pod."""
    rule = EGRESS[profile]
    egress = [
        {"to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
                 "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}}}],
         "ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}]},
        _system("git-server", GIT_SERVER_PORT),
    ]
    if rule.gateway:
        egress.append(_system("llm-gateway", GATEWAY_PORT))
    egress.append(_system("dispatch-api", INGEST_PORT))
    if rule.proxy_port is not None:
        egress.append(_system("egress-proxy", rule.proxy_port))
    if rule.broker:
        egress.append(_system("credential-broker", BROKER_PORT))
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {"name": f"{profile.value}-egress", "namespace": SANDBOX_NAMESPACE},
        "spec": {"podSelector": {"matchLabels": {EGRESS_LABEL: profile.value}}, "policyTypes": ["Egress"], "egress": egress},
    }
