from pydantic import BaseModel
from typing import List, Optional

class UserProfileResponse(BaseModel):
    fullName: str
    title: Optional[str] = ""
    location: Optional[str] = ""
    bio: Optional[str] = ""
    skills: List[str] = []
    role: Optional[str] = "candidate"

    class Config:
        from_attributes = True

class UserProfileUpdate(BaseModel):
    fullName: Optional[str] = None
    title: Optional[str] = None
    location: Optional[str] = None
    bio: Optional[str] = None
    skills: Optional[List[str]] = None
    role: Optional[str] = None