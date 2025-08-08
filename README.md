# Orchestration Service

Central workflow execution engine responsible for coordinating distributed business processes using event sourcing, CQRS, and the Saga pattern. Manages workflow definitions, execution state, event streams, and compensating transactions across multiple services to ensure reliable, auditable, and resilient automation of complex business operations.

## Features

# Orchestration Service


## Getting Started

![Build Status](https://img.shields.io/badge/build-passing-brightgreen)
![License](https://img.shields.io/badge/license-Apache%202.0-blue)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)

## Table of Contents
- [Overview](#overview)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Examples](#examples)
- [API Reference](#api-reference)
- [Testing](#testing)
- [Contributing](#contributing)
- [Release & Roadmap](#release--roadmap)
- [Security & Support](#security--support)
- [License](#license)
- [Authors & Acknowledgments](#authors--acknowledgments)
- [Contact](#contact)

---

## Overview
The Orchestration Service is the central engine for distributed workflow execution in the OPEX Platform. It coordinates business processes across services using event sourcing, CQRS, and the Saga pattern for robust, auditable, and resilient automation.

- **Problem:** Modern enterprises need reliable, distributed workflow automation with full auditability and failure recovery.
- **Solution:** This service manages workflow definitions, execution state, event streams, and compensating transactions across multiple services.

> [See architecture diagrams and ADRs](../CONTEXTS.md)

---

## Features
- Workflow execution and orchestration
- Event sourcing for full auditability
- CQRS (Command Query Responsibility Segregation)
- Saga pattern for distributed transactions and compensation
- API endpoints for workflow management and execution
- Integration with Auth and Metadata services

---

## Prerequisites
- Python 3.10+
- PostgreSQL (or supported DB)
- Docker (optional, for local development)
- [poetry](https://python-poetry.org/) or pip

---

## Installation
```sh
git clone <repo-url>
cd orchestration-service
pip install -r requirements.txt
# or
poetry install
```

### Sample Environment Variables
```sh
export DATABASE_URL=postgresql://user:pass@localhost:5432/orchestration
export SECRET_KEY=supersecret
```

---

## Configuration
- Default config: `src/config.py`
- Key settings:
  - `DATABASE_URL`: Database connection string
  - `SECRET_KEY`: JWT signing key
  - `LOG_LEVEL`: Logging verbosity

---

## Usage
### Start the API server
```sh
uvicorn src.main:app --reload
```

### Common CLI
```sh
python scripts/startup-linux.sh
```

---

## Examples
### Create Workflow (Request)
```json
{
  "name": "My Workflow",
  "description": "Demo workflow",
  "severity": "low",
  "components": [],
  "connections": []
}
```
### Create Workflow (Response)
```json
{
  "id": "workflow-123",
  "name": "My Workflow",
  "status": "DRAFT",
  ...
}
```

---

## API Reference
- [OpenAPI/Swagger Docs](http://localhost:8000/docs)

| Method | Endpoint                  | Description           |
|--------|---------------------------|-----------------------|
| GET    | /workflows                | List workflows        |
| POST   | /workflows                | Create workflow       |
| PUT    | /workflows/{id}           | Update workflow       |
| DELETE | /workflows/{id}           | Archive workflow      |
| POST   | /workflows/{id}/execute   | Execute workflow      |

---

## Testing
```sh
pytest tests/
# Coverage
pytest --cov=src
```

---

## Contributing
- See [CONTRIBUTING.md](CONTRIBUTING.md)
- Branching: `main` for stable, `dev` for active development
- PRs require code review and passing tests

---

## Release & Roadmap
- See [CHANGELOG.md](CHANGELOG.md)
- Upcoming: multi-tenant support, advanced monitoring, pluggable event store

---

## Security & Support
- See [SECURITY.md](SECURITY.md)
- Report vulnerabilities via GitHub Issues

---

## License
Apache-2.0
See [LICENSE](LICENSE)

---

## Authors & Acknowledgments
- Lead: Jake O'Neill (@joneill116)
- Inspired by: Martin Fowler, Chris Richardson, Gregor Hohpe
- Thanks to all contributors and the OPEX Platform team

---

## Contact
- Slack: #opex-platform
- Issues: https://github.com/joneill116/orchestration-service/issues

### Requirements
- Python 3.10+
- PostgreSQL (or supported DB)
- Docker (optional, for local development)

### Installation
```sh
pip install -r requirements.txt
```

### Running the Service
```sh
uvicorn src.main:app --reload
```

### Running Tests
```sh
pytest tests/
```

## Folder Structure
```
src/
  domain/
  application/
  infrastructure/
  api/
  config.py
  main.py
```

## API Overview
- `GET /workflows` - List workflows
- `POST /workflows` - Create workflow
- `PUT /workflows/{id}` - Update workflow
- `DELETE /workflows/{id}` - Archive workflow
- `POST /workflows/{id}/execute` - Execute workflow

## Automation & Code Quality

### Linting & Formatting
- **Black**: `black src tests`
- **isort**: `isort src tests`
- **Ruff**: `ruff check src tests`

### Pre-commit Hooks
Install and activate hooks:
```sh
pip install pre-commit
pre-commit install
pre-commit run --all-files
```

### Continuous Integration
CI runs linting and tests on every PR and push to `main`/`dev` (see `.github/workflows/ci.yml`).

## License
See LICENSE file for details.
