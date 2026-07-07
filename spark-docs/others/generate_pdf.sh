#!/usr/bin/env bash
# =============================================================================
# generate-spark-pdf.sh
# Converts 19 Apache Spark doc HTML pages → individual PDFs → single merged PDF
# Each doc is separated by a blank page break in the final PDF.
#
# Requirements:
#   wkhtmltopdf  →  https://wkhtmltopdf.org/downloads.html
#   Python 3     →  pip3 install pypdf
#
# Usage:
#   chmod +x generate-spark-pdf.sh
#   ./generate-spark-pdf.sh
# =============================================================================

set -e

OUTPUT_DIR="spark_docs_pdf"
FINAL_PDF="spark_apache_docs_s1_to_s6.pdf"

mkdir -p "$OUTPUT_DIR"

# ── URL list (order = final PDF page order) ───────────────────────────────────
declare -a ENTRIES=(
  "https://spark.apache.org/docs/latest/cluster-overview.html|s1_cluster-overview"
  "https://spark.apache.org/docs/latest/job-scheduling.html|s1_job-scheduling"
  "https://spark.apache.org/docs/latest/submitting-applications.html|s2_submitting-applications"
  "https://spark.apache.org/docs/latest/running-on-kubernetes.html|s2_running-on-kubernetes"
  "https://spark.apache.org/docs/latest/configuration.html|s3_configuration"
  "https://spark.apache.org/docs/latest/monitoring.html|s4_monitoring"
  "https://spark.apache.org/docs/latest/hardware-provisioning.html|s4_hardware-provisioning"
  "https://spark.apache.org/docs/latest/tuning.html|s4_tuning"
  "https://spark.apache.org/docs/latest/sql-performance-tuning.html|s4_sql-performance-tuning"
  "https://spark.apache.org/docs/latest/streaming/performance-tips.html|s4_streaming-perf-tips"
  "https://spark.apache.org/docs/latest/streaming/additional-information.html|s4_streaming-additional"
  "https://spark.apache.org/docs/latest/sql-getting-started.html|s5_sql-getting-started"
  "https://spark.apache.org/docs/latest/sql-data-sources.html|s5_sql-data-sources"
  "https://spark.apache.org/docs/latest/sql-data-sources-load-save-functions.html|s5_sql-load-save"
  "https://spark.apache.org/docs/latest/sql-data-sources-generic-options.html|s5_sql-generic-options"
  "https://spark.apache.org/docs/latest/sql-data-sources-troubleshooting.html|s5_sql-troubleshooting"
  "https://spark.apache.org/docs/latest/streaming/index.html|s6_streaming-index"
  "https://spark.apache.org/docs/latest/streaming/getting-started.html|s6_streaming-getting-started"
  "https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html|s6_streaming-apis"
)

# ── Step 1: HTML → individual PDFs via wkhtmltopdf ───────────────────────────
PDF_FILES=()

for entry in "${ENTRIES[@]}"; do
  URL="${entry%%|*}"
  NAME="${entry##*|}"
  OUT="${OUTPUT_DIR}/${NAME}.pdf"

  echo "→ Converting: $NAME"
  wkhtmltopdf \
    --quiet \
    --background \
    --enable-local-file-access \
    --margin-top    15mm \
    --margin-bottom 15mm \
    --margin-left   15mm \
    --margin-right  15mm \
    --page-size A4 \
    --footer-right "[page] / [toPage]" \
    --footer-font-size 8 \
    "$URL" "$OUT"

  PDF_FILES+=("$OUT")
done

echo ""
echo "✅ All pages converted. Merging into: $FINAL_PDF"

# ── Step 2: Merge with Python (pypdf) — blank page break between each doc ────
MERGE_SCRIPT=$(cat << 'PYEOF'
import sys
from pypdf import PdfWriter, PdfReader

*input_files, output_file = sys.argv[1:]

# A4 in points (72 pts = 1 inch)
A4_W = 595.276
A4_H = 841.890

writer = PdfWriter()

for i, path in enumerate(input_files):
    # Insert one blank separator page before every doc except the first
    if i > 0:
        writer.add_blank_page(width=A4_W, height=A4_H)

    reader = PdfReader(path)
    for page in reader.pages:
        writer.add_page(page)

with open(output_file, "wb") as fh:
    writer.write(fh)

print(f"Done: {output_file}  |  {len(writer.pages)} pages total  |  {len(input_files)} docs  |  {len(input_files)-1} blank separators")
PYEOF
)

python3 -c "$MERGE_SCRIPT" "${PDF_FILES[@]}" "$FINAL_PDF"