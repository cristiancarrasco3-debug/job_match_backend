import json
import urllib.request

BASE_URL = "http://127.0.0.1:8000"

jobs = [
    {
        "title": "Desarrollador Fullstack Python / React",
        "company_name": "TechLatam Solutions",
        "location": "Buenos Aires, Argentina",
        "modality": "Remoto",
        "salary_range": "$ 1,500,000 - $ 2,200,000 ARS",
        "requirements": ["Python", "FastAPI", "React Native", "PostgreSQL"],
        "image_url": "https://images.unsplash.com/photo-1549923746-c502d488b3ea?w=400"
    },
    {
        "title": "Mobile App Developer (React Native / Flutter)",
        "company_name": "Innova Mobile",
        "location": "Córdoba, Argentina",
        "modality": "Híbrido",
        "salary_range": "$ 1,800,000 - $ 2,500,000 ARS",
        "requirements": ["React Native", "TypeScript", "Redux", "Firebase"],
        "image_url": "https://images.unsplash.com/photo-1551836022-d5d88e9218df?w=400"
    }
]

candidates = [
    {
        "full_name": "Sofía Martínez",
        "title": "UX/UI Designer & Frontend Dev",
        "location": "Rosario, Argentina",
        "experience_level": "Senior",
        "bio": "Apasionada por crear interfaces intuitivas y limpias para apps móviles.",
        "skills": ["Figma", "React Native", "CSS/Tailwind", "User Research"],
        "image_url": "https://images.unsplash.com/photo-1494790108377-be9c29b29330?w=400"
    }
]

def seed_database():
    print("Cargando datos iniciales en la base de datos...")
    for job in jobs:
        req = urllib.request.Request(
            f"{BASE_URL}/jobs", 
            data=json.dumps(job).encode('utf-8'),
            headers={'Content-Type': 'application/json'}
        )
        try:
            with urllib.request.urlopen(req) as resp:
                print(f" Empleo creado: {job['title']}")
        except Exception as e:
            print(f" Error creando empleo {job['title']}: {e}")

    for cand in candidates:
        req = urllib.request.Request(
            f"{BASE_URL}/candidates", 
            data=json.dumps(cand).encode('utf-8'),
            headers={'Content-Type': 'application/json'}
        )
        try:
            with urllib.request.urlopen(req) as resp:
                print(f" Candidato creado: {cand['full_name']}")
        except Exception as e:
            print(f" Error creando candidato {cand['full_name']}: {e}")

if __name__ == "__main__":
    seed_database()
