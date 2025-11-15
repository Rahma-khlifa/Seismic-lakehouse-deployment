Build & push the custom Superset image

This repository includes a helper PowerShell script to build and push the Superset image to Docker Hub.

Usage (PowerShell):

1. Open PowerShell where Docker is available and authenticated (or run the script to login).

2. Run the script interactively (it will prompt for Docker Hub username and password):

   .\build_and_push_image.ps1

3. Or call with parameters:

   .\build_and_push_image.ps1 -DockerHubUser "mydockerhubuser" -Repo "superset" -Tag "with-extra-deps"

4. After the image is pushed update the Kubernetes Deployment to use your pushed image:

   kubectl set image deployment/superset superset=mydockerhubuser/superset:with-extra-deps -n superset

Security note: the script prompts for password interactively and uses `docker login --password-stdin`. Do not hardcode credentials into scripts or repo.

If you prefer CI-based builds, you can convert the build commands above to a GitHub Actions workflow or a CI job that uses a Docker Hub secret.
