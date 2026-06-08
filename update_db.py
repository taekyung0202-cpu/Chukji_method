# 공공데이터포털에서 '모든' 축제 데이터를 가져와 PostgreSQL 데이터베이스에 저장하는 작업을 수행합니다.

import os
import requests
import psycopg2
from dotenv import load_dotenv
from datetime import datetime
import time

load_dotenv()

API_KEY = os.getenv("PUBLIC_DATA_API_KEY")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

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

def update_all_festivals():
    print(f"[{datetime.now()}] 전체 축제 데이터 갱신을 시작합니다...")

    try:
        conn = psycopg2.connect(
            host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD, port=DB_PORT
        )
        cursor = conn.cursor()

        # 1. 딕셔너리를 바탕으로 CREATE TABLE 쿼리 자동 조립
        columns_sql = [f"{db_col} {db_type}" for db_col, (api_key, db_type) in TARGET_FIELDS.items()]
        
        # 위치 데이터(위도, 경도, PostGIS geom)는 무조건 포함되도록 고정 추가
        columns_sql.extend([
            "latitude FLOAT",
            "longitude FLOAT",
            "geom GEOMETRY(Point, 4326)"
        ])

        create_table_query = f"""
            CREATE TABLE IF NOT EXISTS festivals (
                id SERIAL PRIMARY KEY,
                {', '.join(columns_sql)}
            );
        """
        cursor.execute(create_table_query)

        cursor.execute("TRUNCATE TABLE festivals RESTART IDENTITY;")
        print("기존 데이터를 비웠습니다. 새로운 데이터를 가져옵니다...")

        # 2. 딕셔너리를 바탕으로 INSERT 쿼리 자동 조립
        db_columns = list(TARGET_FIELDS.keys()) + ['latitude', 'longitude', 'geom']
        
        # '%s' 플레이스홀더 갯수 맞추기 (geom은 PostGIS 함수 사용)
        placeholders = ['%s'] * len(TARGET_FIELDS) + ['%s', '%s', 'ST_SetSRID(ST_MakePoint(%s, %s), 4326)']
        
        insert_query = f"""
            INSERT INTO festivals (
                {', '.join(db_columns)}
            ) VALUES (
                {', '.join(placeholders)}
            )
        """

        page_no = 1
        num_of_rows = 1000
        total_inserted = 0

        while True:
            print(f"> {page_no}페이지 데이터 요청 중...")
            url = f"http://api.data.go.kr/openapi/tn_pubr_public_cltur_fstvl_api?serviceKey={API_KEY}&type=json&numOfRows={num_of_rows}&pageNo={page_no}"
            
            response = requests.get(url)
            data = response.json()
            
            items = data.get('response', {}).get('body', {}).get('items', [])
            total_count = int(data.get('response', {}).get('body', {}).get('totalCount', 0))

            if not items:
                break

            for item in items:
                lat_str = item.get('latitude', '')
                lng_str = item.get('longitude', '')

                if lat_str and lng_str:
                    try:
                        lat = float(lat_str)
                        lng = float(lng_str)
                        
                        # 3. 딕셔너리에 설정된 순서대로 API 데이터 추출
                        values = []
                        for db_col, (api_key, db_type) in TARGET_FIELDS.items():
                            values.append(item.get(api_key, ''))
                            
                        # 마지막에 위도, 경도, PostGIS 변환용(경도, 위도) 추가
                        values.extend([lat, lng, lng, lat])
                        
                        cursor.execute(insert_query, tuple(values))
                        total_inserted += 1
                    except ValueError:
                        pass

            if (page_no * num_of_rows) >= total_count:
                break
                
            page_no += 1
            time.sleep(0.5)

        conn.commit()
        print(f"🎉 성공! 총 {total_inserted}개의 축제 데이터가 완벽하게 수집 및 저장되었습니다!")

    except Exception as e:
        print(f"❌ 에러가 발생했습니다: {e}")
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

if __name__ == "__main__":
    update_all_festivals()