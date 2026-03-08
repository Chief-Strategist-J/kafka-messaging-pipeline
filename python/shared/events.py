import json
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime
from typing import Optional, Any


def new_id() -> str:
    return str(uuid.uuid4())

def now_iso() -> str:
    return datetime.utcnow().isoformat() + "Z"

def json_encode(obj: Any) -> bytes:
    return json.dumps(asdict(obj), default=str).encode("utf-8")

def json_decode(data: bytes) -> dict:
    return json.loads(data.decode("utf-8"))


@dataclass
class BaseEvent:
    event_id: str = field(default_factory=new_id)
    event_type: str = ""
    timestamp: str = field(default_factory=now_iso)
    trace_id: str = field(default_factory=new_id)
    correlation_id: Optional[str] = None


@dataclass
class CreateBookingCommand(BaseEvent):
    event_type: str = "CreateBookingCommand"
    saga_id: str = field(default_factory=new_id)
    customer_id: str = ""
    hotel_id: str = ""
    room_type: str = ""
    checkin_date: str = ""
    checkout_date: str = ""
    total_amount: float = 0.0
    idempotency_key: str = field(default_factory=new_id)


@dataclass
class ReserveAvailabilityCommand(BaseEvent):
    event_type: str = "ReserveAvailabilityCommand"
    saga_id: str = ""
    booking_id: str = ""
    hotel_id: str = ""
    room_type: str = ""
    checkin_date: str = ""
    checkout_date: str = ""


@dataclass
class ProcessPaymentCommand(BaseEvent):
    event_type: str = "ProcessPaymentCommand"
    saga_id: str = ""
    booking_id: str = ""
    customer_id: str = ""
    amount: float = 0.0
    currency: str = "INR"
    idempotency_key: str = field(default_factory=new_id)


@dataclass
class SendNotificationCommand(BaseEvent):
    event_type: str = "SendNotificationCommand"
    saga_id: str = ""
    booking_id: str = ""
    customer_id: str = ""
    channel: str = "EMAIL"


@dataclass
class CompensateBookingCommand(BaseEvent):
    event_type: str = "CompensateBookingCommand"
    saga_id: str = ""
    booking_id: str = ""
    reason: str = ""
    failed_step: str = ""


@dataclass
class BookingCreatedEvent(BaseEvent):
    event_type: str = "BookingCreatedEvent"
    saga_id: str = ""
    booking_id: str = ""
    customer_id: str = ""
    hotel_id: str = ""
    room_type: str = ""
    checkin_date: str = ""
    checkout_date: str = ""
    total_amount: float = 0.0
    status: str = "PENDING"


@dataclass
class AvailabilityReservedEvent(BaseEvent):
    event_type: str = "AvailabilityReservedEvent"
    saga_id: str = ""
    booking_id: str = ""
    hotel_id: str = ""
    room_type: str = ""
    checkin_date: str = ""
    success: bool = True
    reason: Optional[str] = None


@dataclass
class PaymentAuthorizedEvent(BaseEvent):
    event_type: str = "PaymentAuthorizedEvent"
    saga_id: str = ""
    booking_id: str = ""
    payment_id: str = ""
    amount: float = 0.0
    gateway_ref: str = ""
    success: bool = True
    reason: Optional[str] = None


@dataclass
class NotificationSentEvent(BaseEvent):
    event_type: str = "NotificationSentEvent"
    saga_id: str = ""
    booking_id: str = ""
    channel: str = "EMAIL"
    success: bool = True


@dataclass
class SagaCompletedEvent(BaseEvent):
    event_type: str = "SagaCompletedEvent"
    saga_id: str = ""
    booking_id: str = ""
    final_state: str = "COMPLETED"
    total_duration_ms: int = 0


@dataclass
class SagaFailedEvent(BaseEvent):
    event_type: str = "SagaFailedEvent"
    saga_id: str = ""
    booking_id: str = ""
    failed_step: str = ""
    reason: str = ""
