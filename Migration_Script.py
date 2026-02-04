# ===============================
# COMPLETE BATCH ANALYTICS PIPELINE - ACTION EXTENSION
# USING BLUE BIRD SCHEMA WITH DATABASE CONNECTION
# ===============================

import pandas as pd
import numpy as np
import itertools
from sqlalchemy import create_engine, text

# ===============================
# 1. DB CONNECTION
# ===============================
engine = create_engine(
    "postgresql+psycopg2://biadmin:biadmin@172.16.134.154:5432/postgres",
    isolation_level="AUTOCOMMIT"
)

print("\n" + "="*60)
print("ACTION EXTENSION ANALYTICS PIPELINE - BLUE BIRD SCHEMA")
print("="*60)

# ===============================
# 2. CHECK AND ADD K_ALPHA COLUMN
# ===============================
print("\n📋 Step 1: Ensuring k_alpha column exists...")

try:
    quality_cols = pd.read_sql("""
        SELECT column_name 
        FROM information_schema.columns 
        WHERE table_schema = 'bronze' 
        AND table_name = 'batch_analytics_quality_ingest'
    """, engine)
    
    if 'k_alpha' not in quality_cols['column_name'].values:
        print("⚠️ Adding k_alpha column to quality_ingest table...")
        with engine.connect() as conn:
            conn.execute(text("ALTER TABLE bronze.batch_analytics_quality_ingest ADD COLUMN k_alpha FLOAT"))
            conn.commit()
        print("✅ k_alpha column added!")
    else:
        print("✅ k_alpha column already exists!")
except Exception as e:
    print(f"⚠️ Could not check/add k_alpha column: {e}")

# ===============================
# 3. CLEAR OLD ANALYTICS DATA
# ===============================
print("\n📋 Step 2: Clearing old analytics data...")

try:
    with engine.connect() as conn:
        conn.execute(text("TRUNCATE TABLE bronze.batch_analytics_sxs_ingest"))
        conn.execute(text("TRUNCATE TABLE bronze.batch_analytics_agreement_ingest"))
        conn.execute(text("TRUNCATE TABLE bronze.batch_analytics_quality_ingest"))
        conn.commit()
    print("✅ Cleared SXS, Agreement, and Quality ingest tables")
except Exception as e:
    print(f"⚠️ Could not clear tables: {e}")

# ===============================
# 4. FETCH ALL BUG IDS
# ===============================
print("\n📋 Step 3: Fetching bug IDs from source data...")

bug_ids = pd.read_sql(
    "SELECT DISTINCT bug_id FROM bronze.batch_analytics_ae_v1_data WHERE bug_id IS NOT NULL",
    engine
)["bug_id"].tolist()

print(f"Found {len(bug_ids)} bug IDs to process")

# ===============================
# 5. MAIN ANALYTICS FUNCTION (BLUE BIRD SCHEMA)
# ===============================
def calculate_analytics(df_raw, bug_id, engine):
    """Calculate SXS, Agreement, and Quality metrics using Blue Bird schema"""
    
    # ===============================
    # COLUMN NORMALIZATION (BLUE BIRD SCHEMA)
    # ===============================
    print(f"   📊 Normalizing columns...")
    
    # Clean column names
    df_raw.columns = df_raw.columns.str.strip().str.lower()
    
    # Create dynamic mapping
    dynamic_column_mapping = {}
    for col in df_raw.columns:
        if 'question_id' in col:
            dynamic_column_mapping[col] = 'Q_ID'
        elif 'answer_id' in col:
            dynamic_column_mapping[col] = 'A_ID'
        elif 'email' in col:
            dynamic_column_mapping[col] = 'EMAIL'
        elif 'sxs_preference' in col:
            dynamic_column_mapping[col] = 'LIKERT'
        elif 'justification' in col:
            dynamic_column_mapping[col] = 'JUSTIFICATION'
        elif 'response_flip' in col:
            dynamic_column_mapping[col] = 'FLIP'
        elif 'bug_id' in col:
            dynamic_column_mapping[col] = 'BUG_ID'
        # Handle M1_R and M2_R based on pattern 'mX_rY' -> 'MX_RY'
        elif col.startswith('m1_r') and col[4:].isdigit():
            dynamic_column_mapping[col] = f'M1_R{col[4:]}'
        elif col.startswith('m2_r') and col[4:].isdigit():
            dynamic_column_mapping[col] = f'M2_R{col[4:]}'
    
    # Apply the dynamic renaming
    df = df_raw.rename(columns=dynamic_column_mapping)
    
    # Add missing columns with default values if not present
    if 'BUG_ID' not in df.columns:
        df['BUG_ID'] = bug_id
    
    if 'FLIP' not in df.columns:
        df['FLIP'] = 0
    
    # Ensure LIKERT column exists
    if 'LIKERT' not in df.columns:
        print(f"   ❌ LIKERT column not found for bug_id: {bug_id}")
        return False
    
    # Ensure all M1_R and M2_R columns exist
    for i in range(1, 14):
        if f'M1_R{i}' not in df.columns:
            df[f'M1_R{i}'] = np.nan
        if f'M2_R{i}' not in df.columns:
            df[f'M2_R{i}'] = np.nan
    
    df["FLIP"] = pd.to_numeric(df["FLIP"], errors="coerce").fillna(0).astype(int)
    
    # Auto-generate RATER
    df["RATER"] = df.groupby("Q_ID").cumcount() + 1
    df["RATER"] = "RATER" + df["RATER"].astype(str)
    
    # ===============================
    # FETCH METADATA
    # ===============================
    meta_query = """
    SELECT
        bug_date,
        workstream,
        bugtype,
        bug_version,
        task,
        reps,
        total_tasks_performed,
        bug_id
    FROM bronze.batch_analytics_metadata
    WHERE bug_id = %(bug_id)s
    """
    
    meta_df = pd.read_sql(meta_query, engine, params={"bug_id": bug_id})
    
    if meta_df.empty:
        print(f"   ⚠️ No metadata found for bug_id: {bug_id}")
        return False
    
    # ===============================
    # 1. LIKERT → RESPONSE (RAW)
    # ===============================
    print(f"   📊 Processing LIKERT responses...")
    
    likert_map = {
        'Response A is much better.': 'A',
        'Response A is better.': 'A',
        'Response A is slightly better.': 'A',
        'Response B is much better.': 'B',
        'Response B is better.': 'B',
        'Response B is slightly better.': 'B',
        'Both responses are about the same.': 'AB'
    }
    
    df["RESPONSE_RAW"] = df["LIKERT"].map(likert_map)
    
    # ===============================
    # 2. APPLY FLIP
    # ===============================
    print(f"   📊 Applying flip logic...")
    
    def apply_flip(resp, flip):
        if pd.isna(resp):
            return None
        if flip == 0:
            return resp
        if resp == "A":
            return "B"
        if resp == "B":
            return "A"
        return "AB"
    
    df["RESPONSE"] = df.apply(
        lambda x: apply_flip(x["RESPONSE_RAW"], x["FLIP"]),
        axis=1
    )
    
    # ===============================
    # 3. SxS FREQUENCIES
    # ===============================
    print(f"   📊 Calculating SxS frequencies...")
    
    sxs_counts = df["LIKERT"].value_counts()
    sxs_df = pd.DataFrame({
        "bug_id": bug_id,
        "preference_label": sxs_counts.index.tolist(),
        "count": sxs_counts.values,
        "percent": (sxs_counts / sxs_counts.sum() * 100).round(4).values
    })
    
    # Merge with metadata
    sxs_final = sxs_df.merge(meta_df, on="bug_id", how="left")
    
    # Order columns properly
    sxs_final = sxs_final[[
        "bug_date", "workstream", "bugtype", "bug_version",
        "task", "reps", "total_tasks_performed", "bug_id",
        "preference_label", "count", "percent"
    ]]
    
    # ===============================
    # 4. QUESTION LEVEL UNANIMITY / DISAGREEMENT
    # ===============================
    print(f"   📊 Calculating Agreement metrics...")
    
    df_q = pd.pivot_table(
        df,
        index="Q_ID",
        columns="RESPONSE",
        values="RATER",
        aggfunc="count",
        fill_value=0
    ).reset_index()
    
    for c in ["A", "AB", "B"]:
        if c not in df_q.columns:
            df_q[c] = 0
    
    df_q["TOTAL_RATERS"] = df_q[["A", "AB", "B"]].sum(axis=1)
    
    df_q["UNANIMITY"] = np.where(
        df_q[["A", "AB", "B"]].gt(0).sum(axis=1) == 1,
        "Unanimous Agreement",
        np.where(
            df_q[["A", "AB", "B"]].gt(0).sum(axis=1) == 2,
            "Partial Agreement",
            "Disagreement"
        )
    )
    
    # Calculate agreement counts
    unanimity_counts = df_q["UNANIMITY"].value_counts().reset_index()
    unanimity_counts.columns = ["agreement_type", "count"]
    unanimity_counts["percent"] = (
        unanimity_counts["count"] / unanimity_counts["count"].sum() * 100
    ).round(4)
    
    agreement_df = unanimity_counts.copy()
    agreement_df["bug_id"] = bug_id
    
    # Merge with metadata
    agreement_final = agreement_df.merge(meta_df, on="bug_id", how="left")
    
    # Order columns properly
    agreement_final = agreement_final[[
        "bug_date", "workstream", "bugtype", "bug_version",
        "task", "reps", "total_tasks_performed", "bug_id",
        "agreement_type", "count", "percent"
    ]]
    
    # ===============================
    # 5. NUMERIC MAPPING FOR K-ALPHA
    # ===============================
    print(f"   📊 Calculating K-alpha...")
    
    NUM_MAP = {"AB": 0, "A": 1, "B": 2}
    df["RESP_NUM"] = df["RESPONSE"].map(NUM_MAP)
    
    # Calculate K-alpha
    pair_dis = []
    pair_total = []
    
    for qid, grp in df.groupby("Q_ID"):
        vals = grp["RESP_NUM"].dropna().tolist()
        if len(vals) < 2:
            continue
        pairs = list(itertools.combinations(vals, 2))
        pair_total.append(len(pairs))
        pair_dis.append(sum(a != b for a, b in pairs))
    
    D0 = sum(pair_dis) / sum(pair_total) if sum(pair_total) > 0 else 0
    
    ratings = df["RESP_NUM"].dropna().tolist()
    if len(ratings) > 0:
        P0 = ratings.count(0) / len(ratings)
        P1 = ratings.count(1) / len(ratings)
        P2 = ratings.count(2) / len(ratings)
        De = 1 - (P0**2 + P1**2 + P2**2)
        K_ALPHA = (De - D0) / De if De > 0 else 0.0
    else:
        De = 0
        K_ALPHA = 0.0
    
    K_ALPHA = round(K_ALPHA, 6)
    
    print(f"   ✓ K-alpha = {K_ALPHA} (D0={round(D0, 6)}, De={round(De, 6)})")
    
    # ===============================
    # 6. NUANCE
    # ===============================
    print(f"   📊 Calculating Nuance metrics...")
    
    df["OVERALL_QUALITY_EQ"] = (df["M1_R10"] == df["M2_R10"]).astype(int)
    df["NUANCE"] = ((df["OVERALL_QUALITY_EQ"] == 1) & (df["RESPONSE"] != "AB")).astype(int)
    
    if "EMAIL" in df.columns:
        user_nuance = df.groupby("EMAIL")["NUANCE"].max()
        
        if not user_nuance.empty:
            nuance_rate = round(user_nuance.mean() * 100, 2)
            nuanced_users = int(user_nuance.sum())
            total_users = int(user_nuance.shape[0])
        else:
            nuance_rate = 0
            nuanced_users = 0
            total_users = 0
    else:
        nuance_rate = 0
        nuanced_users = 0
        total_users = 0
    
    # Create Quality dataframe
    quality_df = pd.DataFrame([{
        "bug_id": bug_id,
        "nuance_rate": nuance_rate,
        "nuanced_users": nuanced_users,
        "total_users": total_users,
        "k_alpha": K_ALPHA
    }])
    
    # Merge with metadata
    quality_final = quality_df.merge(meta_df, on="bug_id", how="left")
    
    # Order columns properly
    quality_final = quality_final[[
        "bug_date", "workstream", "bugtype", "bug_version",
        "task", "reps", "total_tasks_performed", "bug_id",
        "nuance_rate", "nuanced_users", "total_users", "k_alpha"
    ]]
    
    # ===============================
    # 7. INSERT INTO DATABASE
    # ===============================
    try:
        print(f"   💾 Inserting into database...")
        
        # Insert SXS
        sxs_final.to_sql(
            "batch_analytics_sxs_ingest",
            engine,
            schema="bronze",
            if_exists="append",
            index=False,
            method="multi"
        )
        
        # Insert Agreement
        agreement_final.to_sql(
            "batch_analytics_agreement_ingest",
            engine,
            schema="bronze",
            if_exists="append",
            index=False,
            method="multi"
        )
        
        # Insert Quality
        quality_final.to_sql(
            "batch_analytics_quality_ingest",
            engine,
            schema="bronze",
            if_exists="append",
            index=False,
            method="multi"
        )
        
        print(f"   ✅ Successfully inserted for bug_id: {bug_id}")
        return True
        
    except Exception as e:
        print(f"   ❌ FAILED to insert for bug_id {bug_id}: {e}")
        import traceback
        traceback.print_exc()
        return False

# ===============================
# 6. PROCESS ALL BUGS
# ===============================
print(f"\n📋 Step 4: Processing {len(bug_ids)} bugs...")
print("="*60)

success_count = 0
fail_count = 0

for idx, bug_id in enumerate(bug_ids, 1):
    print(f"\n[{idx}/{len(bug_ids)}] Processing: {bug_id[:60]}...")
    
    # Fetch data for this bug_id
    query = """
    SELECT *
    FROM bronze.batch_analytics_ae_v1_data
    WHERE bug_id = %(bug_id)s
    """
    
    try:
        df = pd.read_sql(query, engine, params={"bug_id": bug_id})
        print(f"   📁 Fetched {len(df)} rows")
        
        # Show columns on first iteration
        if idx == 1:
            print(f"   📋 Available columns in ae_v1_data table:")
            for col in df.columns:
                print(f"      - {col}")
        
        if df.empty:
            print("   ⚠️ No data, skipping...")
            continue
        
        # Calculate and insert analytics
        if calculate_analytics(df, bug_id, engine):
            success_count += 1
        else:
            fail_count += 1
            
    except Exception as e:
        print(f"   ❌ Error fetching data: {e}")
        fail_count += 1

# ===============================
# 7. FINAL VERIFICATION
# ===============================
print("\n" + "="*60)
print("📊 PIPELINE COMPLETE - VERIFICATION")
print("="*60)

print(f"\n✅ Successful: {success_count}")
print(f"❌ Failed: {fail_count}")
print(f"📊 Total processed: {len(bug_ids)}")

# Verify data was inserted
print("\n🔍 Verifying inserted data...")

try:
    # Get counts from all tables
    counts_query = """
    SELECT 
        (SELECT COUNT(*) FROM bronze.batch_analytics_sxs_ingest) as sxs_count,
        (SELECT COUNT(*) FROM bronze.batch_analytics_agreement_ingest) as agreement_count,
        (SELECT COUNT(*) FROM bronze.batch_analytics_quality_ingest) as quality_count,
        (SELECT COUNT(DISTINCT bug_id) FROM bronze.batch_analytics_sxs_ingest) as unique_bugs_in_sxs
    """
    
    counts = pd.read_sql(counts_query, engine)
    print("\n📈 Table Counts:")
    print(f"   SXS rows: {counts['sxs_count'].iloc[0]}")
    print(f"   Agreement rows: {counts['agreement_count'].iloc[0]}")
    print(f"   Quality rows: {counts['quality_count'].iloc[0]}")
    print(f"   Unique bugs in SXS: {counts['unique_bugs_in_sxs'].iloc[0]}")
    
    # Check K-alpha values
    print("\n📊 Sample K-alpha values (first 10):")
    k_sample = pd.read_sql("""
        SELECT bug_id, k_alpha, nuance_rate
        FROM bronze.batch_analytics_quality_ingest 
        ORDER BY bug_id 
        LIMIT 10
    """, engine)
    print(k_sample.to_string(index=False))
    
    # Show some non-zero K-alpha values
    print("\n📊 Non-zero K-alpha values:")
    k_non_zero = pd.read_sql("""
        SELECT bug_id, k_alpha, nuance_rate
        FROM bronze.batch_analytics_quality_ingest 
        WHERE k_alpha != 0
        ORDER BY k_alpha DESC
        LIMIT 10
    """, engine)
    
    if len(k_non_zero) > 0:
        print(k_non_zero.to_string(index=False))
    else:
        print("   No non-zero K-alpha values found")
    
    # Check SXS data
    print("\n📊 Sample SXS data with metadata (first 3):")
    sxs_sample = pd.read_sql("""
        SELECT 
            bug_date,
            workstream,
            bugtype,
            bug_id,
            preference_label,
            count,
            percent
        FROM bronze.batch_analytics_sxs_ingest
        ORDER BY bug_date DESC, bug_id
        LIMIT 3
    """, engine)
    print(sxs_sample.to_string(index=False))
    
    # Check Agreement data
    print("\n📊 Sample Agreement data (first 3):")
    agreement_sample = pd.read_sql("""
        SELECT 
            bug_date,
            workstream,
            bug_id,
            agreement_type,
            count,
            percent
        FROM bronze.batch_analytics_agreement_ingest
        ORDER BY bug_date DESC, bug_id
        LIMIT 3
    """, engine)
    print(agreement_sample.to_string(index=False))
    
except Exception as e:
    print(f"⚠️ Could not verify: {e}")

print("\n" + "="*60)
print("🎯 ACTION EXTENSION ANALYTICS COMPLETE - BLUE BIRD SCHEMA!")
print("="*60)
print("\n✅ Tables populated with K-alpha, Nuance, SXS, and Agreement metrics!")