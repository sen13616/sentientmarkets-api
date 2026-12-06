import { defineRailway, github, project, service } from "railway/iac";
// This repository manages only its own resources in the environment. Other
// repositories export their own partial name.
// See https://docs.railway.com/infrastructure-as-code#multi-repo-projects
export const partial = "SentimentAPI";
export default defineRailway(() => {
  const SentimentAPI = service("SentimentAPI", {
    source: github("sen13616/sentientmarkets-api", { branch: "main", checkSuites: false }),
    build: {
      buildEnvironment: "V3",
      builder: "RAILPACK",
      // Only pushes touching what the live service runs trigger a deploy, so
      // docs, research and offline-tool changes don't restart the scheduler
      // mid-job. Nothing in these paths imports from scripts/ or research/.
      // Add a path here if the service ever starts reading files from elsewhere.
      watchPatterns: [
        "/main.py",
        "/api/**",
        "/pipeline/**",
        "/db/**",
        "/requirements.txt",
        "/pyproject.toml",
        "/.python-version",
        "/.railway/**",
      ],
    },
    start: "python3 -m uvicorn main:app --host 0.0.0.0 --port $PORT",
    healthcheck: "/health",
    healthcheckTimeout: 120,
    replicas: { "us-west2": 1 },
    networking: { privateNetworkEndpoint: "sentimentapi" },
  });

  return project("sentientmarkets api", {
    variables: { managed: false },
    resources: [SentimentAPI],
  });
});
