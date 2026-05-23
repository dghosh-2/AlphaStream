"""SEC EDGAR submissions ingestion worker."""

from __future__ import annotations

import argparse
import logging
from typing import Any, Sequence

import httpx

from alphastream.config import get_settings
from alphastream.ingestion.base_worker import BaseIngestionWorker, run_cli

logger = logging.getLogger(__name__)


class EdgarWorker(BaseIngestionWorker):
    """Fetch recent 10-K / 10-Q filing metadata from SEC submissions API."""

    source = "edgar"

    def run(self, ciks: Sequence[str], *, dry_run: bool) -> dict[str, Any]:
        settings = get_settings()
        headers = {"User-Agent": settings.sec_user_agent, "Accept-Encoding": "gzip, deflate"}
        summary: dict[str, Any] = {"records": 0, "errors": [], "ciks": list(ciks)}

        with httpx.Client(timeout=30.0, headers=headers) as client:
            for cik in ciks:
                try:
                    cik_padded = f"{int(str(cik).lstrip('0') or '0'):010d}"
                    url = f"https://data.sec.gov/submissions/CIK{cik_padded}.json"
                    resp = client.get(url)
                    resp.raise_for_status()
                    data = resp.json()
                    name = data.get("name")
                    filings = data.get("filings", {}).get("recent", {})
                    forms = filings.get("form", [])
                    filing_dates = filings.get("filingDate", [])
                    report_dates = filings.get("reportDate", [])
                    accession_numbers = filings.get("accessionNumber", [])
                    primary_documents = filings.get("primaryDocument", [])

                    selected: list[dict[str, Any]] = []
                    for i, form in enumerate(forms):
                        if form not in ("10-K", "10-Q"):
                            continue
                        cik_nopad = str(int(cik_padded))
                        accession = accession_numbers[i]
                        filing_url = (
                            "https://www.sec.gov/cgi-bin/viewer?action=view"
                            f"&cik={cik_nopad}&accession_number={accession}&xbrl_type=v"
                        )
                        selected.append(
                            {
                                "cik": cik_nopad,
                                "company_name": name,
                                "form_type": form,
                                "filed_date": filing_dates[i] if i < len(filing_dates) else None,
                                "period_of_report": report_dates[i] if i < len(report_dates) else None,
                                "filing_url": filing_url,
                            }
                        )

                    payload = {"cik": cik_nopad, "company_name": name, "filings": selected[:40]}
                    summary["records"] += len(payload["filings"])
                    if dry_run:
                        continue
                    self.publish(payload)
                    logger.info("edgar ingested cik=%s filings=%s", cik_nopad, len(payload["filings"]))
                except Exception as exc:  # noqa: BLE001
                    logger.exception("edgar failed cik=%s", cik)
                    summary["errors"].append({"cik": cik, "error": str(exc)})
        return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingest SEC EDGAR filing metadata")
    parser.add_argument(
        "--ciks",
        required=True,
        help="Comma-separated CIKs (with or without leading zeros), e.g. 320193,789019",
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    ciks = [c.strip() for c in args.ciks.split(",") if c.strip()]
    return run_cli(EdgarWorker(), ciks, dry_run=args.dry_run)


if __name__ == "__main__":
    raise SystemExit(main())
