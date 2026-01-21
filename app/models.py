from pydantic import BaseModel, Field
from typing import List, Dict, Any, Optional

class NotificationEvent(BaseModel):
    source: str = Field(..., min_length=1)
    type: str = Field(..., min_length=1)
    recipientId: str = Field(..., min_length=1)
    message: str = Field(..., min_length=1)
    optional_data: Optional[Dict[str, Any]] = Field(default_factory=dict)

class NotificationPreference(BaseModel):
    recipientId: str = Field(..., min_length=1)
    enabledTypes: List[str] = Field(default=["*"])          # "*" = all types
    preferredChannels: List[str] = Field(default=["email"])