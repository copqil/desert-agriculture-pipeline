-- PostgreSQL Schema for Data Engineering Project (CEN2901)
-- Tables: regions, raw_api_responses, climate_daily, soil_hourly, daily_metrics, irrigation_stats, ingestion_runs

-- Enable UUID extension if needed (optional, using serial/identity here)

CREATE TABLE regions (
    region_id SERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL UNIQUE,
    latitude DECIMAL(9, 6) NOT NULL,
    longitude DECIMAL(9, 6) NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE raw_api_responses (
    id BIGSERIAL PRIMARY KEY,
    region_id INT REFERENCES regions(region_id) ON DELETE CASCADE,
    source VARCHAR(50) NOT NULL,
    request_url TEXT NOT NULL,
    http_status INT NOT NULL,
    response_json JSONB NOT NULL,
    retrieved_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE climate_daily (
    region_id INT REFERENCES regions(region_id) ON DELETE CASCADE,
    date_utc DATE NOT NULL,
    t2m DECIMAL(5, 2),
    t2m_max DECIMAL(5, 2),
    t2m_min DECIMAL(5, 2),
    prectotcorr DECIMAL(6, 2),
    allsky_sfc_sw_dwn DECIMAL(7, 2),
    ws10m DECIMAL(5, 2),
    rh2m DECIMAL(5, 2),
    et0_fao_evapotranspiration DECIMAL(5, 2),
    growing_degree_days_base_0_limit_50 DECIMAL(6, 2),
    PRIMARY KEY (region_id, date_utc),
    CONSTRAINT chk_rain_non_negative CHECK (prectotcorr IS NULL OR prectotcorr >= 0),
    CONSTRAINT chk_et0_non_negative CHECK (et0_fao_evapotranspiration IS NULL OR et0_fao_evapotranspiration >= 0),
    CONSTRAINT chk_rh_range CHECK (rh2m IS NULL OR (rh2m >= 0 AND rh2m <= 100))
);

CREATE TABLE soil_hourly (
    region_id INT REFERENCES regions(region_id) ON DELETE CASCADE,
    ts TIMESTAMP WITH TIME ZONE NOT NULL,
    soil_moisture_0_to_1cm DECIMAL(5, 4),
    soil_moisture_3_to_9cm DECIMAL(5, 4),
    soil_temperature_6cm DECIMAL(5, 2),
    soil_temperature_18cm DECIMAL(5, 2),
    soil_temperature_54cm DECIMAL(5, 2),
    PRIMARY KEY (region_id, ts),
    CONSTRAINT chk_soil_moisture_0_1 CHECK (soil_moisture_0_to_1cm IS NULL OR (soil_moisture_0_to_1cm >= 0 AND soil_moisture_0_to_1cm <= 1)),
    CONSTRAINT chk_soil_moisture_3_9 CHECK (soil_moisture_3_to_9cm IS NULL OR (soil_moisture_3_to_9cm >= 0 AND soil_moisture_3_to_9cm <= 1))
);

CREATE TABLE daily_metrics (
    region_id INT REFERENCES regions(region_id) ON DELETE CASCADE,
    date_utc DATE NOT NULL,
    daily_water_deficit_mm DECIMAL(6, 2),
    deficit_7day_mm DECIMAL(7, 2),
    cumulative_gdd DECIMAL(7, 2),
    soil_stress_flag BOOLEAN,
    risk_index DECIMAL(5, 2),
    PRIMARY KEY (region_id, date_utc)
);

CREATE TABLE irrigation_stats (
    id SERIAL PRIMARY KEY,
    region_id INT REFERENCES regions(region_id) ON DELETE SET NULL,
    branch_name VARCHAR(100) NOT NULL,
    survey_source VARCHAR(50) NOT NULL,
    year INT NOT NULL,
    total_area_hectares DECIMAL(10, 2),
    irrigated_area_hectares DECIMAL(10, 2),
    CONSTRAINT uq_irrigation UNIQUE (branch_name, survey_source, year)
);

CREATE TABLE ingestion_runs (
    run_id VARCHAR(100) PRIMARY KEY,
    region_id INT REFERENCES regions(region_id) ON DELETE CASCADE,
    source VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL,
    rows_loaded INT NOT NULL DEFAULT 0,
    rows_rejected INT NOT NULL DEFAULT 0,
    newest_timestamp TIMESTAMP WITH TIME ZONE,
    run_time TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);
