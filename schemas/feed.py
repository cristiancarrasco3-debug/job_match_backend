from pydantic import BaseModel
from typing import List, Optional

# Modelo para las ofertas laborales
class JobCardSchema(BaseModel):
    id: str
    title: str
    company_name: str
    location: str
    modality: str
    salary_range: str
    benefits: List[str]
    requirements: List[str]

# Modelo para perfiles de candidatos
class CandidateCardSchema(BaseModel):
    id: str
    full_name: str
    title: str               # Ej: "Desarrollador Python Jr"
    location: str
    experience_level: str    # Ej: "Junior", "Semi-Senior"
    skills: List[str]
    bio: str
    avatar_url: Optional[str] = None

# Modelo para registrar los swipes
class SwipeSchema(BaseModel):
    user_id: str
    target_id: str
    action: str              # "like" o "dislike"