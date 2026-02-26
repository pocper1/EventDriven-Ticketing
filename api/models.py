from pydantic import BaseModel

class BuyRequest(BaseModel):
    user_id: str
    event_id: str = "event_001"
    quantity: int = 1

class BuyResponse(BaseModel):
    order_id: str
    status: str
    message: str

class ReleaseRandomRequest(BaseModel):
    event_id: str = "event_001"
    min_quantity: int = 100
    max_quantity: int = 1000
    
class ReleaseRequest(BaseModel):
    event_id: str = "event_001"
    quantity: int
