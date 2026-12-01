# 1. Start from a lightweight official Python Linux image
FROM python:3.11-slim

# 2. Set the working directory inside the container
WORKDIR /app

# 3. Ensure Python logs print immediately to Docker stdout
ENV PYTHONUNBUFFERED=1

# 4. Copy & install dependencies first (speeds up future builds via caching)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 5. Copy your script and sample Excel file into the container
COPY process_patients.py .
COPY sample_patient_data.xlsx .

# 6. Command to run when the container starts
CMD ["python", "process_patients.py"]