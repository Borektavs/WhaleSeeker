"""
models.py
=========
Pydantic modely (schémata) pro REST API odpovědi a interní přenos dat.
"""

from datetime import datetime
from typing import Optional
from pydantic import BaseModel, Field


# ──────────────────────────────────────────────────────────────────────────────
# Asset
# ──────────────────────────────────────────────────────────────────────────────

class AssetOut(BaseModel):
    id: int
    symbol: str
    base: str
    quote: str
    is_active: bool


# ──────────────────────────────────────────────────────────────────────────────
# Transaction
# ──────────────────────────────────────────────────────────────────────────────

class TransactionOut(BaseModel):
    id: int
    symbol: str
    trade_id: int
    price: float
    quantity: float
    volume_usd: float
    side: str = Field(description="'B' = Buy, 'S' = Sell")
    event_time: datetime
    trade_time: datetime
    created_at: datetime


class TransactionPage(BaseModel):
    """Stránkovaná odpověď pro výpis transakcí."""
    total: int
    limit: int
    offset: int
    items: list[TransactionOut]


# ──────────────────────────────────────────────────────────────────────────────
# Statistiky
# ──────────────────────────────────────────────────────────────────────────────

class TransactionStats(BaseModel):
    """Souhrnné statistiky transakcí za časové okno."""
    symbol: str
    from_time: datetime
    to_time: datetime
    total_count: int
    buy_count: int
    sell_count: int
    total_volume_usd: float
    avg_volume_usd: float
    max_volume_usd: float
    min_volume_usd: float


# ──────────────────────────────────────────────────────────────────────────────
# Analytics – Volume MA & Buy/Sell Ratio
# ──────────────────────────────────────────────────────────────────────────────

class VolumeMAPoint(BaseModel):
    """Jeden bod klouzavého průměru objemu."""
    bucket: datetime = Field(description="Začátek časového bucketu")
    raw_volume_usd: float
    ma_volume_usd: float = Field(description="Klouzavý průměr objemu")
    trade_count: int


class VolumeMAResult(BaseModel):
    symbol: str
    window_minutes: int = Field(description="Délka okna MA v minutách")
    bucket_minutes: int = Field(description="Granularita bucketů v minutách")
    points: list[VolumeMAPoint]


class BuySellRatioPoint(BaseModel):
    """Jeden bod Buy/Sell poměru."""
    bucket: datetime
    buy_count: int
    sell_count: int
    buy_volume_usd: float
    sell_volume_usd: float
    ratio_count: Optional[float] = Field(None, description="buy_count / sell_count (None pokud sell=0)")
    ratio_volume: Optional[float] = Field(None, description="buy_vol / sell_vol (None pokud sell=0)")


class BuySellRatioResult(BaseModel):
    symbol: str
    bucket_minutes: int
    points: list[BuySellRatioPoint]


# ──────────────────────────────────────────────────────────────────────────────
# WebSocket hub – zpráva pro klienty
# ──────────────────────────────────────────────────────────────────────────────

class WhaleEvent(BaseModel):
    """Real-time notifikace o whale transakci."""
    type: str = "whale_trade"
    symbol: str
    trade_id: int
    price: float
    quantity: float
    volume_usd: float
    side: str
    event_time: datetime
    trade_time: datetime
