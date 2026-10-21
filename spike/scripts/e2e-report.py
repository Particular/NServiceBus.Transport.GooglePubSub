"""Pairs each delivery_attempt logged by the pump with the counts core's policy saw for that delivery.

Usage: python3 -I e2e-report.py <endpoint log> [more logs]
"""
import re
import sys

rows = []
for path in sys.argv[1:]:
    for line in open(path):
        m = re.search(r"^(\S+) info: .*SPIKE delivery: message '(\d+)' delivery_attempt (\d+)", line)
        if m:
            rows.append(("delivery", m.group(1), m.group(2), int(m.group(3)), path))
            continue
        m = re.search(r"^(\S+) info: .*SPIKE policy: message '(\d+)' ImmediateProcessingFailures (\d+) DelayedDeliveriesPerformed (\d+) action (.+?) instance (\S+)", line)
        if m:
            rows.append(("policy", m.group(1), m.group(2), int(m.group(3)), int(m.group(4)), m.group(5), m.group(6)))

rows.sort(key=lambda r: r[1])
messages = {}
for r in rows:
    messages.setdefault(r[2], []).append(r)

for message_id, events in messages.items():
    print(f"message …{message_id[-6:]}")
    pending = {}
    first_move = None
    for e in events:
        if e[0] == "delivery":
            pending[e[4]] = e
            continue
        instance = e[6]
        delivery = next((d for p, d in pending.items() if instance in p), None)
        attempt = delivery[3] if delivery else "?"
        print(f"  {e[1]} {instance} delivery_attempt {attempt:>3} | ImmediateProcessingFailures {e[3]} DelayedDeliveriesPerformed {e[4]} -> {e[5]}")
        if e[5] == "MoveToError":
            first_move = first_move or e
            break
