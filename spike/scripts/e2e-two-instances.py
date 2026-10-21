"""Summarizes a two-instance endpoint run: deliveries until the first MoveToError, and whether
DelayedDeliveriesPerformed went backwards.

Usage: python3 -I e2e-two-instances.py <log of instance i1> <log of instance i2>
"""
import collections
import re
import sys

events = []
for path in sys.argv[1:]:
    for line in open(path):
        m = re.search(r"^(\S+) info: .*SPIKE delivery: message '(\d+)' delivery_attempt (\d+)", line)
        if m:
            events.append((m.group(1), path, "delivery", m.group(2), int(m.group(3))))
        m = re.search(r"^(\S+) info: .*SPIKE policy: message '(\d+)' ImmediateProcessingFailures (\d+) DelayedDeliveriesPerformed (\d+) action (.+?) instance", line)
        if m:
            events.append((m.group(1), path, "policy", m.group(2), int(m.group(3)), int(m.group(4)), m.group(5)))

events.sort()
by_message = collections.defaultdict(list)
for e in events:
    by_message[e[3]].append(e)

print("| Message | Deliveries until the first MoveToError | delivery_attempt at that delivery | Instance switches | DelayedDeliveriesPerformed went backwards |")
print("|---|---:|---:|---:|---|")
for message_id, message_events in by_message.items():
    last_attempt = {}
    deliveries = switches = 0
    previous_instance = previous_delayed = attempt = None
    backwards = moved = False
    for e in message_events:
        if e[2] == "delivery":
            last_attempt[e[1]] = e[4]
            continue
        deliveries += 1
        if previous_instance and previous_instance != e[1]:
            switches += 1
        previous_instance = e[1]
        if previous_delayed is not None and e[5] < previous_delayed:
            backwards = True
        previous_delayed = e[5]
        if e[6] == "MoveToError":
            attempt = last_attempt.get(e[1])
            moved = True
            break
    print(f"| …{message_id[-6:]} | {deliveries if moved else f'{deliveries} (not moved)'} | {attempt if moved else '-'} | {switches} | {'yes' if backwards else 'no'} |")
