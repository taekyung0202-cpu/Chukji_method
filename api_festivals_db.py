# 공공데이터포털에서 '모든' 축제 데이터를 가져와 PostgreSQL 데이터베이스에 저장하는 작업을 수행합니다.

import os
import requests
import psycopg2
from dotenv import load_dotenv
from datetime import datetime
import time
import hashlib
import json
import logging

# 1. 보안 설정 불러오기
load_dotenv()

API_KEY = os.getenv("PUBLIC_DATA_API_KEY")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

# 2. 로깅(Log) 설정: 누적 방식(Append)으로 파일에 기록
logger = logging.getLogger("FestivalSyncLogger")
logger.setLevel(logging.INFO)
file_handler = logging.FileHandler('api_festivals_sync.log', encoding='utf-8')
formatter = logging.Formatter('[%(asctime)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)


# ⭐️ [사용자 설정 구간] ⭐️
# 원하는 항목만 남기고 지우거나, 새로운 항목을 추가할 수 있습니다.
# 형식: "DB컬럼명": ("API응답키", "DB데이터타입")
TARGET_FIELDS = {
    "fstvl_nm": ("fstvlNm", "VARCHAR(255)"),             # 축제명
    "opar": ("opar", "VARCHAR(255)"),                    # 개최장소
    "start_date": ("fstvlStartDate", "VARCHAR(50)"),     # 축제시작일자
    "end_date": ("fstvlEndDate", "VARCHAR(50)"),         # 축제종료일자
    "description": ("fstvlCo", "TEXT"),                  # 축제내용
    "mnnst_nm": ("mnnstNm", "VARCHAR(255)"),             # 주관기관명
    "auspc_instt_nm": ("auspcInsttNm", "VARCHAR(255)"),  # 주최기관명
    "suprt_instt_nm": ("suprtInsttNm", "VARCHAR(255)"),  # 후원기관명
    "phone_number": ("phoneNumber", "VARCHAR(100)"),     # 전화번호
    "homepage_url": ("homepageUrl", "TEXT"),             # 홈페이지주소
    "relate_info": ("relateInfo", "TEXT"),               # 관련정보
    "rdnmadr": ("rdnmadr", "VARCHAR(500)"),              # 소재지도로명주소
    "lnmadr": ("lnmadr", "VARCHAR(500)"),                # 소재지지번주소
    "reference_date": ("referenceDate", "VARCHAR(50)"),  # 데이터기준일자
    "instt_code": ("instt_code", "VARCHAR(100)"),        # 제공기관코드
    "instt_nm": ("instt_nm", "VARCHAR(255)"),            # 제공기관기관명
}

def get_hash(text):
    """문자열을 SHA-256 해시값으로 변환"""
    return hashlib.sha256(str(text).encode('utf-8')).hexdigest()

def update_api_festivals():
    print(f"[{datetime.now()}] api_festivals 덮어쓰기(Upsert) 갱신을 시작합니다...")
    logger.info("=== 🚀 데이터 동기화 시작 ===")

    all_fetched_items = [] # JSON 파일로 저장하기 위해 모든 데이터를 담을 리스트
    stats = {"CREATED": 0, "UPDATED": 0, "SKIPPED": 0, "ERROR": 0}

    try:
        conn = psycopg2.connect(
            host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD, port=DB_PORT
        )
        cursor = conn.cursor()

        # 4. api_festivals 테이블 생성 (생성일, 수정일, 해시 컬럼 포함)
        columns_sql = [f"{db_col} {db_type}" for db_col, (_, db_type) in TARGET_FIELDS.items()]
        create_table_query = f"""
            CREATE TABLE IF NOT EXISTS api_festivals (
                festival_hash VARCHAR(64) PRIMARY KEY, -- 고유 식별자
                {', '.join(columns_sql)},
                latitude FLOAT,
                longitude FLOAT,
                geom GEOMETRY(Point, 4326),
                content_hash VARCHAR(64),              -- 변경 감지용
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """
        cursor.execute(create_table_query)
        conn.commit()
        
        # 5. 기존 DB에 있는 해시값과 데이터 상태(content_hash), 필드값을 미리 가져옴
        db_cols_list = list(TARGET_FIELDS.keys())
        cols_query = "SELECT festival_hash, content_hash, " + ", ".join(db_cols_list) + " FROM api_festivals;"
        cursor.execute(cols_query)
        existing_records = {}
        for row in cursor.fetchall():
            festival_hash = row[0]
            content_hash = row[1]
            field_values = {db_cols_list[i]: row[2 + i] for i in range(len(db_cols_list))}
            existing_records[festival_hash] = {"content_hash": content_hash, "fields": field_values}

        # 6. 동적 쿼리 준비
        db_cols = ['festival_hash'] + list(TARGET_FIELDS.keys()) + ['latitude', 'longitude', 'geom', 'content_hash']
        insert_placeholders = ['%s'] * (len(TARGET_FIELDS) + 3) + ['ST_SetSRID(ST_MakePoint(%s, %s), 4326)', '%s']
        insert_query = f"INSERT INTO api_festivals ({', '.join(db_cols)}) VALUES ({', '.join(insert_placeholders)});"

        update_set_clauses = ', '.join([f"{col} = %s" for col in TARGET_FIELDS.keys()])
        update_query = f"""
            UPDATE api_festivals 
            SET {update_set_clauses},
                latitude = %s, longitude = %s, geom = ST_SetSRID(ST_MakePoint(%s, %s), 4326),
                content_hash = %s, updated_at = CURRENT_TIMESTAMP
            WHERE festival_hash = %s;
        """

        page_no = 1
        num_of_rows = 1000
        max_retries = 5
        retry_interval = 3

        while True:
            print(f"> {page_no}페이지 데이터 요청 중...")
            url = f"http://api.data.go.kr/openapi/tn_pubr_public_cltur_fstvl_api?serviceKey={API_KEY}&type=json&numOfRows={num_of_rows}&pageNo={page_no}"
            
            response = None
            for attempt in range(1, max_retries + 1):
                try:
                    headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}
                    response = requests.get(url, headers=headers, timeout=10)
                    response.raise_for_status()
                    break
                except Exception as e:
                    if attempt < max_retries:
                        print(f"  ⚠️ 요청 실패 ({attempt}/{max_retries}): {str(e)[:60]}...")
                        logger.warning(f"API 요청 실패 시도 {attempt}/{max_retries} - {str(e)}")
                        time.sleep(retry_interval)
                    else:
                        print(f"  ❌ 재시도 {max_retries}회 초과 - 페이지 {page_no} 스킵")
                        logger.error(f"[CRITICAL] 페이지 {page_no} API 요청 실패 ({max_retries}회 재시도 모두 실패): {str(e)}")
                        response = None
            
            if response is None:
                break
            
            data = response.json()
            
            items = data.get('response', {}).get('body', {}).get('items', [])
            total_count = int(data.get('response', {}).get('body', {}).get('totalCount', 0))

            if not items:
                break

            for item in items:
                all_fetched_items.append(item) # JSON 저장용

                #해시 생성: 축제명 + 시작일 + 장소
                fstvl_nm = item.get('fstvlNm', '이름없음')
                start_date = item.get('fstvlStartDate', '')
                opar = item.get('opar', '')
                festival_hash = get_hash(f"{fstvl_nm}_{start_date}_{opar}")

                # 변경 감지용 해시 생성: 축제명 + 시작일 + 장소 + 설명 + 주최기관명
                content_hash = get_hash(json.dumps(item, sort_keys=True))

                lat_str = item.get('latitude', '')
                lng_str = item.get('longitude', '')

                if lat_str and lng_str:
                    try:
                        lat, lng = float(lat_str), float(lng_str)
                        
                        target_values = [item.get(api_key, '') for _, (api_key, _) in TARGET_FIELDS.items()]

                        # 상태 판별 로직: 생성(CREATED), 스킵(SKIPPED), 업데이트(UPDATED)
                        if festival_hash not in existing_records:
                            # DB에 없는 새로운 축제 -> INSERT
                            insert_vals = [festival_hash] + target_values + [lat, lng, lng, lat, content_hash]
                            cursor.execute(insert_query, tuple(insert_vals))
                            existing_records[festival_hash] = {"content_hash": content_hash, "fields": dict(zip(db_cols_list, target_values))}
                            logger.info(f"[CREATED] {fstvl_nm} (hash: {festival_hash[:8]})")
                            stats["CREATED"] += 1

                        elif existing_records[festival_hash]["content_hash"] == content_hash:
                            # DB에 있고 내용도 같음 -> 변경사항 없음 (SKIP)
                            logger.info(f"[SKIPPED] {fstvl_nm} (내용 변경 없음)")
                            stats["SKIPPED"] += 1

                        else:
                            # DB에 있지만 내용이 수정됨 -> UPDATE
                            # 변경된 필드 감지
                            old_fields = existing_records[festival_hash]["fields"]
                            new_fields_dict = dict(zip(db_cols_list, target_values))
                            changed_fields = []
                            
                            for field_name in db_cols_list:
                                old_val = old_fields.get(field_name, '')
                                new_val = new_fields_dict.get(field_name, '')
                                if old_val != new_val:
                                    changed_fields.append(f"{field_name}: '{str(old_val)[:30]}' → '{str(new_val)[:30]}'")
                            
                            update_vals = target_values + [lat, lng, lng, lat, content_hash, festival_hash]
                            cursor.execute(update_query, tuple(update_vals))
                            existing_records[festival_hash] = {"content_hash": content_hash, "fields": new_fields_dict}
                            
                            changes_str = ", ".join(changed_fields) if changed_fields else "좌표 업데이트"
                            logger.info(f"[UPDATED] {fstvl_nm}\n  변경사항: {changes_str}")
                            stats["UPDATED"] += 1
                            
                    except ValueError:
                        stats["ERROR"] += 1
                        logger.error(f"[ERROR] {fstvl_nm} - 위경도 변환 실패")

            if (page_no * num_of_rows) >= total_count:
                break
                
            page_no += 1
            time.sleep(0.5)

        conn.commit()
        
        # 8. 결과를 JSON 파일로 저장
        backup_dir = "api_festivals_backup"
        os.makedirs(backup_dir, exist_ok=True)
        
        timestamp = datetime.now().strftime("%Y%m%d%H%M")
        json_filename = os.path.join(backup_dir, f"{timestamp}_api_festivals.json")
        with open(json_filename, 'w', encoding='utf-8') as f:
            json.dump(all_fetched_items, f, ensure_ascii=False, indent=2)
            
        summary = f"🎉 동기화 완료! [신규: {stats['CREATED']}, 수정: {stats['UPDATED']}, 스킵: {stats['SKIPPED']}, 오류: {stats['ERROR']}]"
        print(summary)
        print(f"📁 백업 파일 생성됨: {json_filename}")
        logger.info(summary)
        logger.info("=== 🏁 데이터 동기화 종료 ===\n")

    except Exception as e:
        print(f"❌ 에러가 발생했습니다: {e}")
        logger.error(f"[CRITICAL ERROR] {e}")
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

if __name__ == "__main__":
    update_api_festivals()