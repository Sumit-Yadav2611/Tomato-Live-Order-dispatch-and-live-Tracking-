"""Pydantic v2 schemas with strict validation and OpenAPI examples."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

RoleLiteral = Literal["customer", "restaurant", "rider", "admin"]
OrderStatusLiteral = Literal[
    "PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"
]


class Coordinates(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0, examples=[12.9716])
    lng: float = Field(..., ge=-180.0, le=180.0, examples=[77.5946])


class RegisterRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=120, examples=["alice@tomato.live"])
    password: str = Field(..., min_length=6, max_length=128, examples=["secret123"])
    role: RoleLiteral = Field(..., examples=["customer"])
    name: str = Field(default="", max_length=120, examples=["Alice"])
    lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)
    capacity: int = Field(default=2, ge=1, le=5)


class LoginRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=120)
    password: str = Field(..., min_length=1, max_length=128)


class OrderItem(BaseModel):
    name: str = Field(..., min_length=1, max_length=120, examples=["Hyderabadi Biryani"])
    qty: int = Field(default=1, ge=1, le=50)
    price: float = Field(..., gt=0, le=100_000, examples=[280.0])

    @model_validator(mode="before")
    @classmethod
    def normalize_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict):
            d = dict(data)
            if "qty" not in d and "quantity" in d:
                d["qty"] = d["quantity"]
            if "price" not in d and "unit_price" in d:
                d["price"] = d["unit_price"]
            return d
        return data


class CreateOrderRequest(BaseModel):
    restaurant_id: str = Field(..., min_length=1, max_length=100, examples=["rest_abc123"])
    items: list[OrderItem] = Field(default_factory=list, max_length=100)
    total: float | None = Field(default=None, gt=0, le=500_000, examples=[280.0])
    delivery_location: Coordinates | None = None
    delivery_address: str = Field(default="", max_length=300)
    notes: str = Field(default="", max_length=500)
    apply_surge: bool = Field(
        default=False,
        description="When true, adds dynamic surge_fee to total. False keeps exact item/total sum for payment webhook predictability.",
    )

    @model_validator(mode="before")
    @classmethod
    def normalize_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict):
            d = dict(data)
            if "total" not in d and "amount" in d:
                d["total"] = d["amount"]
            if "delivery_location" not in d:
                if "dropoff" in d and isinstance(d["dropoff"], dict):
                    d["delivery_location"] = d["dropoff"]
                elif "lat" in d and "lng" in d:
                    d["delivery_location"] = {"lat": d["lat"], "lng": d["lng"]}
            return d
        return data

    @model_validator(mode="after")
    def require_items_or_total(self) -> "CreateOrderRequest":
        if not self.items and self.total is None:
            raise ValueError("Either non-empty 'items' or positive 'total' must be provided")
        return self


class UpdateOrderStatusRequest(BaseModel):
    status: OrderStatusLiteral = Field(..., examples=["READY"])
    reason: str | None = Field(default=None, max_length=300)
    note: str | None = Field(default=None, max_length=300)


class RiderLocationRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0, examples=[12.9716])
    lng: float = Field(..., ge=-180.0, le=180.0, examples=[77.5946])
    heading: float | None = Field(default=None, ge=0.0, le=360.0)
    speed_kmh: float | None = Field(default=None, ge=0.0, le=120.0)
    timestamp: float | None = Field(default=None, description="Optional unix epoch seconds")

    @model_validator(mode="before")
    @classmethod
    def normalize_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict):
            d = dict(data)
            if "lng" not in d and "lon" in d:
                d["lng"] = d["lon"]
            if "speed_kmh" not in d and "speed" in d:
                d["speed_kmh"] = d["speed"]
            return d
        return data


class SupportAskRequest(BaseModel):
    order_id: str | None = Field(default=None, max_length=100, examples=["ord_abc123"])
    question: str = Field(
        ...,
        min_length=2,
        max_length=1000,
        examples=["Where is my order and why is it late?"],
    )


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=5, ge=0, le=500)
    restaurants: int = Field(default=2, ge=0, le=200)
    customers: int = Field(default=5, ge=0, le=500)
    near: Coordinates = Field(default_factory=lambda: Coordinates(lat=12.9716, lng=77.5946))
    rider_capacity: int = Field(default=2, ge=1, le=5)

    @field_validator("near", mode="before")
    @classmethod
    def normalize_near(cls, value: Any) -> Any:
        if isinstance(value, dict) and "lng" not in value and "lon" in value:
            v = dict(value)
            v["lng"] = v["lon"]
            return v
        return value


class PaymentWebhookData(BaseModel):
    order_id: str = Field(..., min_length=1)
    amount: float | None = Field(default=None, ge=0)
    currency: str = Field(default="INR")
    reason: str | None = None


class PaymentWebhookPayload(BaseModel):
    id: str = Field(..., min_length=1)
    type: str = Field(..., min_length=1)
    data: PaymentWebhookData
