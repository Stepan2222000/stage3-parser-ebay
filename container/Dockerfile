# eBay Photo Parser Container
# Uses Playwright base image with browsers preinstalled

FROM mcr.microsoft.com/playwright/python:v1.57.0-noble

# Install Xvfb for virtual display mode
RUN apt-get update && apt-get install -y xvfb && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-fetch Camoufox binaries and geoip data
RUN python -m camoufox fetch

# Copy application code
COPY app ./app

ENV PYTHONPATH=/app/app
ENV PYTHONUNBUFFERED=1

CMD ["python", "-m", "parser_ebay.main"]
