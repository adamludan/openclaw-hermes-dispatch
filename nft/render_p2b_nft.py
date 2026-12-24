#!/usr/bin/env python3
"""P2-B nft Rule Renderer — Correct IPv4/IPv6 Families.

P0-Rev2-1: Correct nft families (ip for IPv4, ip6 for IPv6).
Worker: default DROP, only Gateway port allowed.
Gateway: only approved Provider IP:443, DNS only specified resolvers.
No arbitrary IPv6 egress (P0-Rev2-6).
"""
import os, sys, json

def render_worker_rules(gw_veth_ip, gw_port=9090, dns_resolvers=None):
    """Render nft rules for Worker netns.

    P0-Rev2-1: Correct families.
    P0-Rev2-2: Worker default DROP.
    P0-Rev2-3: Only Gateway port allowed.
    P0-Rev2-5: DNS only specified resolvers.
    P0-Rev2-6: No arbitrary IPv6 egress.
    """
    dns_resolvers = dns_resolvers or []
    rules = []
    rules.append("# P2-B Worker netns nft rules")
    rules.append("table ip p2b_worker_egress {")
    rules.append("    chain output {")
    rules.append("        type filter hook output priority 0; policy drop;  # P0-Rev2-2: default DROP")
    rules.append("")
    rules.append("        # Allow loopback")
    rules.append("        iifname \"lo\" counter accept")
    rules.append("")
    rules.append("        # Allow established/related")
    rules.append("        ct state established,related counter accept")
    rules.append("")
    rules.append("        # Allow Gateway (veth peer)")
    rules.append("        ip daddr %s tcp dport %d counter accept" % (gw_veth_ip, gw_port))
    rules.append("")
    if dns_resolvers:
        rules.append("        # DNS only to specified resolvers (P0-Rev2-5)")
        for resolver in dns_resolvers:
            rules.append("        ip daddr %s udp dport 53 counter accept" % resolver)
            rules.append("        ip daddr %s tcp dport 53 counter accept" % resolver)
    rules.append("")
    rules.append("        # Block all other IPv4 egress (default DROP)")
    rules.append("    }")
    rules.append("}")
    rules.append("")
    # P0-Rev2-6: No arbitrary IPv6 egress — separate ip6 table, default DROP
    rules.append("table ip6 p2b_worker_egress6 {")
    rules.append("    chain output {")
    rules.append("        type filter hook output priority 0; policy drop;  # P0-Rev2-6: IPv6 default DROP")
    rules.append("        iifname \"lo\" counter accept")
    rules.append("        ct state established,related counter accept")
    # If Gateway has IPv6, allow it
    rules.append("        # Gateway IPv6 (if applicable)")
    rules.append("    }")
    rules.append("}")
    return "\n".join(rules)


def render_gateway_rules(primary_pins, backup_pins, dns_resolvers=None):
    """Render nft rules for Gateway netns.

    P0-Rev2-1: Correct families — ip for IPv4, ip6 for IPv6.
    P0-Rev2-4: Gateway only approved Provider IP:443.
    P0-Rev2-5: DNS only specified resolvers.
    P0-Rev2-6: No arbitrary IPv6 egress.
    """
    dns_resolvers = dns_resolvers or []
    primary_pins = primary_pins or []
    backup_pins = backup_pins or []

    rules = []
    rules.append("# P2-B Gateway netns nft rules")

    # IPv4 rules (SenseNova etc.)
    rules.append("table ip p2b_gw_egress {")
    rules.append("    chain output {")
    rules.append("        type filter hook output priority 0; policy drop;  # default DROP")
    rules.append("        iifname \"lo\" counter accept")
    rules.append("        ct state established,related counter accept")
    rules.append("")
    rules.append("        # Gateway only approved Provider IP:443 (P0-Rev2-4)")
    for pin in backup_pins:
        rules.append("        ip daddr %s tcp dport 443 counter accept" % pin)
    for pin in primary_pins:
        if ":" not in pin:  # IPv4
            rules.append("        ip daddr %s tcp dport 443 counter accept" % pin)
    rules.append("")
    if dns_resolvers:
        rules.append("        # DNS only specified resolvers (P0-Rev2-5)")
        for resolver in dns_resolvers:
            rules.append("        ip daddr %s udp dport 53 counter accept" % resolver)
            rules.append("        ip daddr %s tcp dport 53 counter accept" % resolver)
    rules.append("    }")
    rules.append("}")
    rules.append("")

    # IPv6 rules (Agnes etc.) — P0-Rev2-1: correct ip6 family, P0-Rev2-6: no arbitrary egress
    rules.append("table ip6 p2b_gw_egress6 {")
    rules.append("    chain output {")
    rules.append("        type filter hook output priority 0; policy drop;  # P0-Rev2-6: IPv6 default DROP")
    rules.append("        iifname \"lo\" counter accept")
    rules.append("        ct state established,related counter accept")
    rules.append("")
    rules.append("        # Gateway only approved Provider IPv6:443 (P0-Rev2-4)")
    for pin in primary_pins:
        if ":" in pin:  # IPv6
            rules.append("        ip6 daddr %s tcp dport 443 counter accept" % pin)
    for pin in backup_pins:
        if ":" in pin:  # IPv6
            rules.append("        ip6 daddr %s tcp dport 443 counter accept" % pin)
    rules.append("")
    if dns_resolvers:
        rules.append("        # DNS only specified resolvers (P0-Rev2-5)")
        for resolver in dns_resolvers:
            if ":" in resolver:  # IPv6 resolver
                rules.append("        ip6 daddr %s udp dport 53 counter accept" % resolver)
                rules.append("        ip6 daddr %s tcp dport 53 counter accept" % resolver)
            else:
                rules.append("        # IPv4 resolver in ip6 table — skip")
    rules.append("    }")
    rules.append("}")

    return "\n".join(rules)


if __name__ == "__main__":
    # Demo: render rules for Agnes (IPv6) + SenseNova (IPv4)
    primary_pins = ["2606:4700::6812:133e", "2606:4700::6812:123e"]
    backup_pins = ["180.184.249.196"]
    dns_resolvers = ["127.0.0.1"]
    gw_ip = "10.200.0.1"

    print("=== Worker Rules ===")
    print(render_worker_rules(gw_ip, 9090, dns_resolvers))
    print("\n=== Gateway Rules ===")
    print(render_gateway_rules(primary_pins, backup_pins, dns_resolvers))
