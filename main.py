import os
import re
import math
import json
import shutil
import urllib.request
import urllib.parse
from datetime import datetime, timedelta
from typing import List, Optional, Dict
from contextlib import asynccontextmanager

import bcrypt
import jwt
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Depends, status, WebSocket, WebSocketDisconnect, File, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, EmailStr
from sqlalchemy import create_engine, Column, String, Integer, Text, JSON, Float, DateTime, or_
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session

# --- CARGA DE VARIABLES DE ENTORNO (.ENV Y RENDER) ---
load_dotenv()

SECRET_KEY = os.getenv("SECRET_KEY", "fallback_secret_key_change_in_production")
ALGORITHM = os.getenv("ALGORITHM", "HS256")
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("ACCESS_TOKEN_EXPIRE_MINUTES", "10080"))
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./jobmatch.db")

BASE_URL = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")

security = HTTPBearer()

# --- CONFIGURACIÓN DE BASE DE DATOS ---
if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)

# connect_args solo aplica si es SQLite
engine_kwargs = {}
if "sqlite" in DATABASE_URL:
    engine_kwargs["connect_args"] = {"check_same_thread": False}

engine = create_engine(DATABASE_URL, **engine_kwargs)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


# --- ESQUEMAS DE PERFIL ---
class UserProfileResponse(BaseModel):
    fullName: str
    title: str
    location: str
    bio: str
    skills: List[str]
    role: str

    class Config:
        from_attributes = True


class UserProfileUpdate(BaseModel):
    fullName: Optional[str] = None
    title: Optional[str] = None
    location: Optional[str] = None
    bio: Optional[str] = None
    skills: Optional[List[str]] = None
    role: Optional[str] = None


# --- MODELOS DE BASE DE DATOS (ORM) ---
class DBUser(Base):
    __tablename__ = "users"

    id = Column(String, primary_key=True, index=True)
    email = Column(String, unique=True, index=True, nullable=False)
    hashed_password = Column(String, nullable=False)
    full_name = Column(String)
    role = Column(String, default="candidate")
    avatar_url = Column(String, nullable=True)
    title = Column(String, nullable=True, default="")
    location = Column(String, nullable=True, default="")
    bio = Column(Text, nullable=True, default="")
    skills = Column(JSON, nullable=True, default=[])


class DBJob(Base):
    __tablename__ = "jobs"

    id = Column(String, primary_key=True, index=True)
    title = Column(String)
    company_name = Column(String)
    location = Column(String)
    latitude = Column(Float, nullable=True)
    longitude = Column(Float, nullable=True)
    modality = Column(String)
    salary_range = Column(String)
    requirements = Column(JSON)
    image_url = Column(String)


class DBCandidate(Base):
    __tablename__ = "candidates"

    id = Column(String, primary_primary=True, index=True)
    full_name = Column(String)
    title = Column(String)
    location = Column(String)
    latitude = Column(Float, nullable=True)
    longitude = Column(Float, nullable=True)
    experience_level = Column(String)
    bio = Column(Text)
    skills = Column(JSON)
    image_url = Column(String)


class DBSwipe(Base):
    __tablename__ = "swipes"

    id = Column(Integer, primary_key=True, autoincrement=True)
    user_id = Column(String, index=True)
    target_id = Column(String, index=True)
    action = Column(String)


class DBMatch(Base):
    __tablename__ = "matches"

    id = Column(String, primary_key=True, index=True)
    user1_id = Column(String, index=True)
    user2_id = Column(String, index=True)
    name = Column(String)
    role = Column(String)
    avatar = Column(String)
    last_message = Column(String)


class DBMessage(Base):
    __tablename__ = "messages"

    id = Column(Integer, primary_key=True, autoincrement=True)
    match_id = Column(String, index=True)
    sender_id = Column(String)
    text = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)


# --- CICLO DE VIDA Y STARTUP SEGURO ---
UPLOAD_DIR = "uploads"

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Creación segura al iniciar la aplicación
    os.makedirs(UPLOAD_DIR, exist_ok=True)
    try:
        Base.metadata.create_all(bind=engine)
    except Exception as e:
        print(f"Error al inicializar las tablas de la BD: {e}")
    yield

# --- APP FASTAPI ---
app = FastAPI(
    title="JobMatch Production API",
    description="Backend completo con autenticación JWT, archivos multimedia, WebSockets y match mutuo real.",
    version="3.0.0",
    lifespan=lifespan
)

# Servir archivos estáticos
os.makedirs(UPLOAD_DIR, exist_ok=True)
app.mount("/static", StaticFiles(directory=UPLOAD_DIR), name="static")

# Middleware CORS
origins = ["*"]
if os.getenv("FRONTEND_URL"):
    origins.append(os.getenv("FRONTEND_URL"))

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# --- DEPENDENCIA DE SESIÓN DB ---
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# --- HEALTH CHECK ENDPOINT (CRUCIAL PARA RENDER) ---
@app.get("/")
def health_check():
    return {"status": "ok", "message": "JobMatch Backend en ejecución."}


# --- GESTOR DE WEBSOCKETS ---
class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, List[WebSocket]] = {}

    async def connect(self, match_id: str, websocket: WebSocket):
        await websocket.accept()
        if match_id not in self.active_connections:
            self.active_connections[match_id] = []
        self.active_connections[match_id].append(websocket)

    def disconnect(self, match_id: str, websocket: WebSocket):
        if match_id in self.active_connections:
            self.active_connections[match_id].remove(websocket)
            if not self.active_connections[match_id]:
                del self.active_connections[match_id]

    async def broadcast(self, match_id: str, message_data: dict):
        if match_id in self.active_connections:
            for connection in self.active_connections[match_id]:
                await connection.send_text(json.dumps(message_data))

manager = ConnectionManager()


@app.websocket("/ws/chat/{match_id}")
async def websocket_endpoint(websocket: WebSocket, match_id: str, db: Session = Depends(get_db)):
    await manager.connect(match_id, websocket)
    try:
        while True:
            data_str = await websocket.receive_text()
            data = json.loads(data_str)
            
            sender_id = data.get("sender_id")
            text = data.get("text")

            if sender_id and text:
                new_msg = DBMessage(
                    match_id=match_id,
                    sender_id=sender_id,
                    text=text
                )
                db.add(new_msg)

                match_obj = db.query(DBMatch).filter(DBMatch.id == match_id).first()
                if match_obj:
                    match_obj.last_message = text

                db.commit()

                await manager.broadcast(match_id, {
                    "match_id": match_id,
                    "sender_id": sender_id,
                    "text": text,
                    "created_at": str(new_msg.created_at)
                })
    except WebSocketDisconnect:
        manager.disconnect(match_id, websocket)


# --- AUXILIARES GEO ---
def geocode_address(address: str):
    if not address or len(address.strip()) < 3:
        return None, None
    try:
        url = f"https://nominatim.openstreetmap.org/search?q={urllib.parse.quote(address)}&format=json&limit=1"
        req = urllib.request.Request(url, headers={'User-Agent': 'JobMatchApp/1.0'})
        with urllib.request.urlopen(req) as response:
            data = json.loads(response.read().decode())
            if data:
                return float(data[0]['lat']), float(data[0]['lon'])
    except Exception as e:
        print(f"Error al geocodificar dirección '{address}': {e}")
    return None, None


def haversine_distance(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    R = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (math.sin(dlat / 2) ** 2 +
         math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon / 2) ** 2)
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return R * c


# --- SEGURIDAD Y JWT ---
def verify_password(plain_password: str, hashed_password: str) -> bool:
    return bcrypt.checkpw(plain_password.encode('utf-8'), hashed_password.encode('utf-8'))


def get_password_hash(password: str) -> str:
    pwd_bytes = password.encode('utf-8')
    salt = bcrypt.gensalt()
    return bcrypt.hashpw(pwd_bytes, salt).decode('utf-8')


def create_access_token(data: dict, expires_delta: Optional[timedelta] = None) -> str:
    to_encode = data.copy()
    expire = datetime.utcnow() + (expires_delta or timedelta(minutes=15))
    to_encode.update({"exp": expire})
    return jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)


def get_current_user(
    credentials: HTTPAuthorizationCredentials = Depends(security),
    db: Session = Depends(get_db)
) -> DBUser:
    token = credentials.credentials
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        email: str = payload.get("sub")
        if email is None:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token inválido.")
    except jwt.PyJWTError:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token inválido o expirado.")

    user = db.query(DBUser).filter(DBUser.email == email).first()
    if user is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Usuario no encontrado.")
    return user


# --- MODELOS PYDANTIC ---
class UserRegister(BaseModel):
    email: EmailStr
    password: str
    full_name: str
    role: Optional[str] = "candidate"


class UserLogin(BaseModel):
    email: EmailStr
    password: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user_id: str
    email: str
    full_name: str


class JobCard(BaseModel):
    id: Optional[str] = None
    title: str
    company_name: str
    location: str
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    modality: str
    salary_range: str
    requirements: List[str]
    image_url: str

    class Config:
        from_attributes = True


class CandidateCard(BaseModel):
    id: Optional[str] = None
    full_name: str
    title: str
    location: str
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    experience_level: str
    bio: str
    skills: List[str]
    image_url: str

    class Config:
        from_attributes = True


class SwipePayload(BaseModel):
    target_id: str
    action: str


class ChatMessage(BaseModel):
    match_id: str
    sender_id: str
    text: str

    class Config:
        from_attributes = True


class MatchItem(BaseModel):
    id: str
    name: str
    role: str
    avatar: str
    lastMessage: str

    class Config:
        from_attributes = True


def parse_min_salary(salary_str: str) -> int:
    clean_str = salary_str.replace(",", "").replace(".", "")
    numbers = re.findall(r'\d+', clean_str)
    return int(numbers[0]) if numbers else 0


# --- UPLOAD ---
@app.post("/upload")
async def upload_file(
    file: UploadFile = File(...),
    current_user: DBUser = Depends(get_current_user)
):
    file_extension = file.filename.split(".")[-1]
    filename = f"{current_user.id}_{int(datetime.utcnow().timestamp())}.{file_extension}"
    file_path = os.path.join(UPLOAD_DIR, filename)

    with open(file_path, "wb") as buffer:
        shutil.copyfileobj(file.file, buffer)

    relative_url = f"/static/{filename}"
    full_url = f"{BASE_URL}{relative_url}" if BASE_URL else relative_url

    return {"url": full_url}


# --- AUTENTICACIÓN ---
@app.post("/auth/register", response_model=TokenResponse)
def register_user(user_data: UserRegister, db: Session = Depends(get_db)):
    db_user = db.query(DBUser).filter(DBUser.email == user_data.email).first()
    if db_user:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="El correo electrónico ya está registrado."
        )

    user_id = f"usr-{int(datetime.utcnow().timestamp())}"
    hashed_pwd = get_password_hash(user_data.password)

    new_user = DBUser(
        id=user_id,
        email=user_data.email,
        hashed_password=hashed_pwd,
        full_name=user_data.full_name,
        role=user_data.role
    )
    db.add(new_user)
    db.commit()

    access_token = create_access_token(
        data={"sub": new_user.email, "id": new_user.id},
        expires_delta=timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    )

    return TokenResponse(
        access_token=access_token,
        user_id=new_user.id,
        email=new_user.email,
        full_name=new_user.full_name
    )


@app.post("/auth/login", response_model=TokenResponse)
def login_user(credentials: UserLogin, db: Session = Depends(get_db)):
    user = db.query(DBUser).filter(DBUser.email == credentials.email).first()
    if not user or not verify_password(credentials.password, user.hashed_password):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Credenciales incorrectas."
        )

    access_token = create_access_token(
        data={"sub": user.email, "id": user.id},
        expires_delta=timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    )

    return TokenResponse(
        access_token=access_token,
        user_id=user.id,
        email=user.email,
        full_name=user.full_name
    )


# --- PERFIL Y CUENTA ---
@app.get("/users/me", response_model=UserProfileResponse)
def get_my_profile(current_user: DBUser = Depends(get_current_user)):
    return UserProfileResponse(
        fullName=current_user.full_name or "",
        title=current_user.title or "",
        location=current_user.location or "",
        bio=current_user.bio or "",
        skills=current_user.skills or [],
        role=current_user.role or "candidate"
    )


@app.put("/users/me", response_model=UserProfileResponse)
def update_my_profile(
    profile_data: UserProfileUpdate,
    current_user: DBUser = Depends(get_current_user),
    db: Session = Depends(get_db)
):
    if profile_data.fullName is not None:
        current_user.full_name = profile_data.fullName
    if profile_data.title is not None:
        current_user.title = profile_data.title
    if profile_data.location is not None:
        current_user.location = profile_data.location
    if profile_data.bio is not None:
        current_user.bio = profile_data.bio
    if profile_data.skills is not None:
        current_user.skills = profile_data.skills
    if profile_data.role is not None:
        current_user.role = profile_data.role

    db.commit()
    db.refresh(current_user)

    return UserProfileResponse(
        fullName=current_user.full_name or "",
        title=current_user.title or "",
        location=current_user.location or "",
        bio=current_user.bio or "",
        skills=current_user.skills or [],
        role=current_user.role or "candidate"
    )


@app.delete("/users/me", status_code=status.HTTP_204_NO_CONTENT)
def delete_my_account(
    current_user: DBUser = Depends(get_current_user),
    db: Session = Depends(get_db)
):
    db.query(DBSwipe).filter(DBSwipe.user_id == current_user.id).delete()
    db.delete(current_user)
    db.commit()
    return None


# --- CREACIÓN DE REGISTROS ---
@app.post("/jobs", response_model=JobCard)
def create_job(job_data: JobCard, db: Session = Depends(get_db)):
    lat, lng = job_data.latitude, job_data.longitude
    if lat is None or lng is None:
        lat, lng = geocode_address(job_data.location)

    job_id = job_data.id or f"job-{int(datetime.utcnow().timestamp())}"

    new_job = DBJob(
        id=job_id,
        title=job_data.title,
        company_name=job_data.company_name,
        location=job_data.location,
        latitude=lat,
        longitude=lng,
        modality=job_data.modality,
        salary_range=job_data.salary_range,
        requirements=job_data.requirements,
        image_url=job_data.image_url
    )
    db.add(new_job)
    db.commit()
    db.refresh(new_job)
    return new_job


@app.post("/candidates", response_model=CandidateCard)
def create_candidate(candidate_data: CandidateCard, db: Session = Depends(get_db)):
    lat, lng = candidate_data.latitude, candidate_data.longitude
    if lat is None or lng is None:
        lat, lng = geocode_address(candidate_data.location)

    cand_id = candidate_data.id or f"cand-{int(datetime.utcnow().timestamp())}"

    new_candidate = DBCandidate(
        id=cand_id,
        full_name=candidate_data.full_name,
        title=candidate_data.title,
        location=candidate_data.location,
        latitude=lat,
        longitude=lng,
        experience_level=candidate_data.experience_level,
        bio=candidate_data.bio,
        skills=candidate_data.skills,
        image_url=candidate_data.image_url
    )
    db.add(new_candidate)
    db.commit()
    db.refresh(new_candidate)
    return new_candidate


# --- FEEDS Y SWIPES ---
@app.get("/feed/jobs", response_model=List[JobCard])
def get_jobs_feed(
    modality: Optional[str] = None,
    technology: Optional[str] = None,
    min_salary: Optional[int] = None,
    user_lat: Optional[float] = None,
    user_lng: Optional[float] = None,
    max_distance_km: Optional[float] = 50,
    db: Session = Depends(get_db),
    current_user: DBUser = Depends(get_current_user)
):
    swiped_ids = [s.target_id for s in db.query(DBSwipe.target_id).filter(DBSwipe.user_id == current_user.id).all()]
    query = db.query(DBJob).filter(DBJob.id.not_in(swiped_ids))

    if modality and modality.lower() != "todos":
        query = query.filter(DBJob.modality.ilike(modality))

    jobs = query.all()

    if user_lat is not None and user_lng is not None:
        jobs = [
            j for j in jobs
            if j.latitude is not None and j.longitude is not None and
            haversine_distance(user_lat, user_lng, j.latitude, j.longitude) <= max_distance_km
        ]

    if technology:
        tech_term = technology.strip().lower()
        jobs = [
            j for j in jobs
            if any(tech_term in req.lower() for req in j.requirements) or tech_term in j.title.lower()
        ]

    if min_salary and min_salary > 0:
        jobs = [j for j in jobs if parse_min_salary(j.salary_range) >= min_salary]

    return jobs


@app.get("/feed/candidates", response_model=List[CandidateCard])
def get_candidates_feed(
    user_lat: Optional[float] = None,
    user_lng: Optional[float] = None,
    max_distance_km: Optional[float] = 50,
    db: Session = Depends(get_db),
    current_user: DBUser = Depends(get_current_user)
):
    swiped_ids = [s.target_id for s in db.query(DBSwipe.target_id).filter(DBSwipe.user_id == current_user.id).all()]
    swiped_ids.append(current_user.id)

    candidates = db.query(DBCandidate).filter(DBCandidate.id.not_in(swiped_ids)).all()

    if user_lat is not None and user_lng is not None:
        candidates = [
            c for c in candidates
            if c.latitude is not None and c.longitude is not None and
            haversine_distance(user_lat, user_lng, c.latitude, c.longitude) <= max_distance_km
        ]

    return candidates


@app.post("/swipe")
def process_swipe(
    payload: SwipePayload, 
    db: Session = Depends(get_db),
    current_user: DBUser = Depends(get_current_user)
):
    user_id = current_user.id
    target_id = payload.target_id

    existing_swipe = db.query(DBSwipe).filter(
        DBSwipe.user_id == user_id,
        DBSwipe.target_id == target_id
    ).first()

    if existing_swipe:
        existing_swipe.action = payload.action
    else:
        new_swipe = DBSwipe(
            user_id=user_id,
            target_id=target_id,
            action=payload.action
        )
        db.add(new_swipe)

    is_match = False

    if payload.action == "like":
        reciprocal_like = db.query(DBSwipe).filter(
            DBSwipe.user_id == target_id,
            DBSwipe.target_id == user_id,
            DBSwipe.action == "like"
        ).first()

        if reciprocal_like:
            is_match = True
            match_id = f"match-{''.join(sorted([user_id, target_id]))}"

            existing_match = db.query(DBMatch).filter(DBMatch.id == match_id).first()
            if not existing_match:
                target_user = db.query(DBUser).filter(DBUser.id == target_id).first()
                target_job = db.query(DBJob).filter(DBJob.id == target_id).first()
                target_cand = db.query(DBCandidate).filter(DBCandidate.id == target_id).first()

                name = "Contacto"
                avatar = ""
                role = "Match"

                if target_user:
                    name = target_user.full_name or "Contacto"
                    avatar = target_user.avatar_url or ""
                    role = target_user.role or "Usuario"
                elif target_job:
                    name = target_job.company_name or target_job.title
                    avatar = target_job.image_url or ""
                    role = target_job.title
                elif target_cand:
                    name = target_cand.full_name
                    avatar = target_cand.image_url or ""
                    role = target_cand.title

                db.add(DBMatch(
                    id=match_id,
                    user1_id=user_id,
                    user2_id=target_id,
                    name=name,
                    role=role,
                    avatar=avatar,
                    last_message="¡Nuevo Match en común!"
                ))

    db.commit()

    return {
        "status": "success",
        "action": payload.action,
        "is_match": is_match
    }


@app.post("/swipe/undo")
def undo_last_swipe(
    db: Session = Depends(get_db),
    current_user: DBUser = Depends(get_current_user)
):
    last_swipe = db.query(DBSwipe).filter(
        DBSwipe.user_id == current_user.id
    ).order_by(DBSwipe.id.desc()).first()

    if not last_swipe:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="No hay swipes recientes.")

    db.delete(last_swipe)
    db.commit()

    return {"status": "success", "message": f"Swipe revertido para {last_swipe.target_id}"}


# --- MATCHES Y CHAT ---
@app.get("/matches", response_model=List[MatchItem])
def get_user_matches(
    db: Session = Depends(get_db),
    current_user: DBUser = Depends(get_current_user)
):
    matches = db.query(DBMatch).filter(
        or_(DBMatch.user1_id == current_user.id, DBMatch.user2_id == current_user.id)
    ).all()

    return [
        MatchItem(
            id=m.id,
            name=m.name,
            role=m.role,
            avatar=m.avatar,
            lastMessage=m.last_message or ""
        )
        for m in matches
    ]


@app.get("/messages/{match_id}", response_model=List[ChatMessage])
def get_messages(
    match_id: str, 
    db: Session = Depends(get_db),
    current_user: DBUser = Depends(get_current_user)
):
    return db.query(DBMessage).filter(DBMessage.match_id == match_id).order_by(DBMessage.created_at.asc()).all()


@app.post("/messages")
def send_message(
    message: ChatMessage, 
    db: Session = Depends(get_db),
    current_user: DBUser = Depends(get_current_user)
):
    new_msg = DBMessage(
        match_id=message.match_id,
        sender_id=current_user.id,
        text=message.text
    )
    db.add(new_msg)

    match_obj = db.query(DBMatch).filter(DBMatch.id == message.match_id).first()
    if match_obj:
        match_obj.last_message = message.text

    db.commit()
    return {"status": "success", "message": "Mensaje guardado correctamente."}