import os
import random
from dataclasses import dataclass
from datetime import date
from pathlib import Path

STUDENT_ID = "M2026201208"
SEED = 2026201208


@dataclass(frozen=True)
class City:
    name: str
    slug: str
    latitude: float
    longitude: float


ALL_CITIES = [
    City("Bakı", "baku", 40.4093, 49.8671),
    City("Gəncə", "ganja", 40.6828, 46.3606),
    City("Sumqayıt", "sumgait", 40.5855, 49.6317),
    City("Şəki", "shaki", 41.1919, 47.1706),
    City("Lənkəran", "lankaran", 38.7529, 48.8475),
    City("Quba", "guba", 41.3611, 48.5134),
    City("Naxçıvan", "nakhchivan", 39.2089, 45.4122),
    City("Şamaxı", "shamakhi", 40.6303, 48.6414),
    City("Qəbələ", "gabala", 40.9814, 47.8458),
    City("Mingəçevir", "mingachevir", 40.7640, 47.0595),
]
CITIES = random.Random(SEED).sample(ALL_CITIES, 3)

TIMEZONE = "Asia/Baku"
INITIAL_START = date.fromisoformat(os.getenv("W5_INITIAL_START", "2026-11-01"))
LOOKBACK_DAYS = int(os.getenv("W5_LOOKBACK_DAYS", "2"))

WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
AIR_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WEATHER_FIELDS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]
AIR_FIELDS = ["pm2_5", "pm10", "nitrogen_dioxide", "ozone"]
SOURCES = {"weather": (WEATHER_URL, WEATHER_FIELDS), "air": (AIR_URL, AIR_FIELDS)}

WHO_PM25_24H = 15.0

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
QUARANTINE_DIR = DATA_DIR / "quarantine"
GOLD_DIR = DATA_DIR / "gold"
WAREHOUSE_DB = DATA_DIR / "warehouse.duckdb"
LOG_FILE = ROOT / "logs" / "pipeline.log"


@dataclass(frozen=True)
class HttpConfig:
    timeout_s: float = float(os.getenv("W5_TIMEOUT_S", "20"))
    max_retries: int = int(os.getenv("W5_MAX_RETRIES", "5"))
    base_delay_s: float = float(os.getenv("W5_BASE_DELAY_S", "1"))
    max_delay_s: float = float(os.getenv("W5_MAX_DELAY_S", "30"))


def city_by_slug(slug: str) -> City:
    return next(city for city in ALL_CITIES if city.slug == slug)
