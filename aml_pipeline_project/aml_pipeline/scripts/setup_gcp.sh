#!/bin/bash
# scripts/setup_gcp.sh
# Provisions all GCP infrastructure needed for the AML pipeline
# Run once before starting the project.
#
# Usage:
#   export GCP_PROJECT_ID=your-project-id
#   chmod +x scripts/setup_gcp.sh
#   ./scripts/setup_gcp.sh

set -euo pipefail

# ─── Colour helpers ───────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'
info()    { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error()   { echo -e "${RED}[ERROR]${NC} $*"; exit 1; }

# ─── Validate environment ─────────────────────────────────────────────────────
[[ -z "${GCP_PROJECT_ID:-}" ]] && error "GCP_PROJECT_ID environment variable not set."

PROJECT_ID="$GCP_PROJECT_ID"
REGION="${GCP_REGION:-us-central1}"
BUCKET_NAME="${PROJECT_ID}-aml-data"
BIGTABLE_INSTANCE="aml-hot-transactions"
PUBSUB_TOPIC="aml-transactions-stream"
PUBSUB_SUB="aml-transactions-sub"

echo ""
echo "=================================================="
echo "  AML Pipeline — GCP Infrastructure Setup"
echo "=================================================="
echo "  Project  : $PROJECT_ID"
echo "  Region   : $REGION"
echo "  Bucket   : $BUCKET_NAME"
echo "=================================================="
echo ""

# ─── Enable APIs ──────────────────────────────────────────────────────────────
info "Enabling required GCP APIs..."
gcloud services enable \
    bigquery.googleapis.com \
    bigtable.googleapis.com \
    bigtableadmin.googleapis.com \
    pubsub.googleapis.com \
    dataflow.googleapis.com \
    storage.googleapis.com \
    --project="$PROJECT_ID"
info "APIs enabled ✓"

# ─── GCS Bucket ───────────────────────────────────────────────────────────────
info "Creating GCS bucket: gs://$BUCKET_NAME"
if gsutil ls "gs://$BUCKET_NAME" &>/dev/null; then
    warn "Bucket gs://$BUCKET_NAME already exists — skipping."
else
    gsutil mb -p "$PROJECT_ID" -l "$REGION" "gs://$BUCKET_NAME"
    # Organise bucket with prefixes
    echo "placeholder" | gsutil cp - "gs://$BUCKET_NAME/raw/.keep"
    echo "placeholder" | gsutil cp - "gs://$BUCKET_NAME/sas_exports/.keep"
    echo "placeholder" | gsutil cp - "gs://$BUCKET_NAME/dataflow/temp/.keep"
    info "GCS bucket created ✓"
fi

# ─── BigQuery Datasets ────────────────────────────────────────────────────────
info "Creating BigQuery datasets (Bronze / Silver / Gold)..."
for DATASET in aml_bronze aml_silver aml_gold; do
    if bq ls --project_id="$PROJECT_ID" "$DATASET" &>/dev/null; then
        warn "Dataset $DATASET already exists — skipping."
    else
        bq --location="$REGION" mk \
            --dataset \
            --description="AML Pipeline — ${DATASET} layer" \
            "${PROJECT_ID}:${DATASET}"
        info "Dataset $DATASET created ✓"
    fi
done

# ─── BigTable Instance ────────────────────────────────────────────────────────
info "Creating BigTable instance: $BIGTABLE_INSTANCE"
if cbt -project "$PROJECT_ID" listinstances 2>/dev/null | grep -q "$BIGTABLE_INSTANCE"; then
    warn "BigTable instance $BIGTABLE_INSTANCE already exists — skipping."
else
    gcloud bigtable instances create "$BIGTABLE_INSTANCE" \
        --project="$PROJECT_ID" \
        --cluster="$BIGTABLE_INSTANCE-cluster" \
        --cluster-zone="${REGION}-a" \
        --cluster-num-nodes=1 \
        --display-name="AML Hot Transactions" \
        --instance-type=PRODUCTION
    info "BigTable instance created ✓"

    # Create table and column family
    cbt -project "$PROJECT_ID" -instance "$BIGTABLE_INSTANCE" \
        createtable recent_transactions
    cbt -project "$PROJECT_ID" -instance "$BIGTABLE_INSTANCE" \
        createfamily recent_transactions tx_data
    info "BigTable table and column family created ✓"
fi

# ─── Pub/Sub Topic & Subscription ─────────────────────────────────────────────
info "Creating Pub/Sub topic: $PUBSUB_TOPIC"
if gcloud pubsub topics describe "$PUBSUB_TOPIC" --project="$PROJECT_ID" &>/dev/null; then
    warn "Topic $PUBSUB_TOPIC already exists — skipping."
else
    gcloud pubsub topics create "$PUBSUB_TOPIC" --project="$PROJECT_ID"
    info "Pub/Sub topic created ✓"
fi

info "Creating Pub/Sub subscription: $PUBSUB_SUB"
if gcloud pubsub subscriptions describe "$PUBSUB_SUB" --project="$PROJECT_ID" &>/dev/null; then
    warn "Subscription $PUBSUB_SUB already exists — skipping."
else
    gcloud pubsub subscriptions create "$PUBSUB_SUB" \
        --topic="$PUBSUB_TOPIC" \
        --project="$PROJECT_ID" \
        --ack-deadline=60 \
        --message-retention-duration=7d
    info "Pub/Sub subscription created ✓"
fi

# ─── Summary ──────────────────────────────────────────────────────────────────
echo ""
echo "=================================================="
echo -e "  ${GREEN}Infrastructure setup complete!${NC}"
echo "=================================================="
echo "  ✓ GCS bucket        : gs://$BUCKET_NAME"
echo "  ✓ BigQuery datasets : aml_bronze, aml_silver, aml_gold"
echo "  ✓ BigTable instance : $BIGTABLE_INSTANCE"
echo "  ✓ Pub/Sub topic     : $PUBSUB_TOPIC"
echo ""
echo "  Next step: python scripts/generate_sample_data.py"
echo "=================================================="
echo ""
