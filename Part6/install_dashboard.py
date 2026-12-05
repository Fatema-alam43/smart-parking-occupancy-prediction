"""Part 6: copy the dashboard and the alert rule into Part 4's Grafana folders.

Part 4's docker-compose.yml mounts Part4/grafana into the Grafana container, so Grafana
loads whatever is in there. Run once, then restart Grafana:

    python install_dashboard.py
    cd ../Part4 && docker compose restart grafana
"""

import shutil

import common

FILES = ["grafana/dashboards/smart_parking.json", "grafana/provisioning/alerting/smart_parking_alerts.yml"]

for rel in FILES:
    target = common.PART4 / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(common.HERE / rel, target)
    print("copied", rel, "->", target)
print("Now run: cd ../Part4 && docker compose restart grafana")
