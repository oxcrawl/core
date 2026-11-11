#!/usr/bin/env python3
"""Read current AWS public EC2 prices and estimate the regional compute baseline.
No resources are created. This is a compute subtotal, never a total AWS bill.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
import json
import subprocess


def hourly_price(region, instance):
    filters = {
        "regionCode": region, "instanceType": instance,
        "operatingSystem": "Linux", "tenancy": "Shared",
        "preInstalledSw": "NA", "capacitystatus": "Used",
        "productFamily": "Compute Instance",
    }
    command = ["aws", "pricing", "get-products", "--region", "us-east-1", "--service-code", "AmazonEC2", "--filters"]
    command += [f"Type=TERM_MATCH,Field={key},Value={value}" for key, value in filters.items()]
    command += ["--output", "json"]
    response = json.loads(subprocess.check_output(command, text=True, timeout=90))
    prices = set()
    for entry in response["PriceList"]:
        product = json.loads(entry)
        for term in product.get("terms", {}).get("OnDemand", {}).values():
            for dimension in term["priceDimensions"].values():
                if dimension["unit"] == "Hrs" and dimension.get("beginRange") == "0":
                    prices.add(Decimal(dimension["pricePerUnit"]["USD"]))
    if len(prices) != 1:
        raise RuntimeError(f"ambiguous or absent public on-demand price for {region}/{instance}: {prices}")
    return prices.pop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hours", type=Decimal, default=Decimal(730))
    parser.add_argument("--worker-hosts", type=int, default=3)
    args = parser.parse_args()
    if args.worker_hosts < 3 or args.hours <= 0:
        parser.error("use at least three worker hosts per region and positive hours")
    layout = [(region, role, instance, count)
              for region in ["ap-northeast-1", "ap-southeast-1"]
              for role, instance, count in [("worker", "c7i.2xlarge", args.worker_hosts),
                                             ("pd", "c7i.large", 3), ("tikv", "i3.large", 3)]]
    def row(item):
        region, role, instance, count = item
        hourly = hourly_price(region, instance)
        monthly = hourly * count * args.hours
        return {"region": region, "role": role, "instance": instance, "hosts": count,
                "usd_per_host_hour": str(hourly), "monthly_compute_usd": str(monthly.quantize(Decimal("0.01")))}
    with ThreadPoolExecutor(max_workers=6) as pool:
        rows = list(pool.map(row, layout))
    total = sum(Decimal(row["monthly_compute_usd"]) for row in rows)
    print(json.dumps({"queried_at": datetime.now(timezone.utc).isoformat(), "source": "AWS Price List API; public Linux shared on-demand",
                      "hours": str(args.hours), "rows": rows, "monthly_compute_subtotal_usd": str(total),
                      "excluded": ["ALBs and LCUs", "EBS and snapshots", "NAT gateways and processing", "S3 storage and requests", "public IPv4", "regional and internet transfer", "logs and metrics", "gateway fleet", "backup and restore traffic"],
                      "capacity_note": "Initial placement estimate only; no 128-replica performance certification. Dedicated ASG and independent 3-AZ PD/TiKV are prerequisites."}, indent=2))

if __name__ == "__main__":
    main()
