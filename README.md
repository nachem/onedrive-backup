# OneDrive Backup

OneDrive Backup is an open source tool for backing up OneDrive data, with first-class support for AWS deployment and Docker-based builds. It is designed for reliability, automation, and easy integration into cloud or on-premises workflows.

## Features

- Incremental and full backup of OneDrive files
- AWS deployment support (ECS, Lambda, etc.)
- Docker container for easy scheduling and automation
- Flexible configuration via YAML files
- Optional credentials file (uses AWS IAM/environment by default)

## Building the App Locally

You can build a standalone executable using the provided `build_exe.py` script:

```bash
python build_exe.py
```

This will generate a distributable executable in the `build/` directory.

## Building with Docker

A `Dockerfile` is provided for containerized builds. To build the Docker image:

```bash
docker build -t onedrive-backup .
```

To run the container:

```bash
docker run --rm -v $(pwd)/config:/app/config onedrive-backup
```

> **Note:** When the Docker container starts, it will perform the backup/update operation and then quit automatically. This is suitable for scheduled or one-off backup jobs.

## Configuration Files

Configuration files are located in the `config/` directory:

- `config.yaml`: Main configuration for backup sources, destinations, and options.
- `credentials.yaml`: (Optional) Only required for non-AWS authentication. If you are using AWS IAM roles or environment credentials, this file is not needed.
- `credentials.yaml.template`: Example template for manual credential configuration.

## AWS Deployment

The deployed scheduled backup runs on **AWS ECS Fargate Spot**, not the local
runner. See the [AWS deployment and operations guide](aws-deploy.md#operating-the-existing-aws-backup)
for resource discovery, task status, CloudWatch logs, and stuck-job recovery.
The generic resource names in the setup examples are not necessarily the names
in the existing deployment.

The daily monitor sends error/warning emails only for unresolved failures, stuck
or incomplete runs, or monitor errors. A file error that recovers automatically
before the run ends does not trigger an alert. Healthy runs are silent except for
the monthly health email on the 1st of the month at 12:00 Jerusalem time.

Backup payloads use **S3 Glacier Instant Retrieval**, not Intelligent-Tiering.
Avoid unnecessary reads and full metadata scans: even `HeadObject` requests
incur charges. See the [Glacier access-cost safety rules](aws-deploy.md#glacier-storage-and-access-cost-safety)
before downloads, restores, or bulk verification.

When using AWS, credentials can be provided via IAM roles, environment variables,
or the optional `credentials.yaml` file.

## Quick Start

1. Clone the repository.
2. Edit `config/config.yaml` to match your backup requirements.
3. (Optional) Edit `config/credentials.yaml` if not using AWS IAM roles.
4. Build and run using Docker or locally as described above.

## Contributing

Contributions are welcome! Please open issues or pull requests for bug fixes, features, or documentation improvements.

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.

---

For more details, see the documentation in the `docs/` folder.
