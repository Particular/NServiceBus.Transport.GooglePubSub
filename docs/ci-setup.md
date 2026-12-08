# Set up Google Cloud for CI

The CI workflow, `.github/workflows/ci.yml`, runs the tests against a Google Cloud project. It signs in through Workload Identity Federation, which exchanges the GitHub Actions OIDC token for short-lived Google credentials, so the repository stores no service account key. Follow these steps once per repository to create the Google Cloud resources that sign-in needs, and to set the GitHub Actions variables that point the workflow at them.

The steps work for any repository whose workflow uses `google-github-actions/auth` with the same three variables. [Testing and CI](testing.md) describes how the workflow uses the project.

## Before you start

- Install the [Google Cloud CLI](https://cloud.google.com/sdk/docs/install) (`gcloud`) and the [GitHub CLI](https://cli.github.com/) (`gh`).
- Create the Google Cloud project, with billing enabled. Use a project dedicated to testing, because the tests create and delete topics and subscriptions.
- Get the Owner role on the project, or roles that let you enable services and manage IAM, service accounts, and workload identity pools.
- Get write access to the GitHub repository, to set its variables.

Run the commands in order in one session. Later steps use variables that earlier steps set.

## 1. Sign in to the Google Cloud CLI

```powershell
gcloud auth login
gcloud auth list
```

`gcloud auth list` marks the active account with `*`. If the active account is not the one with access to the project, switch to it:

```powershell
gcloud config set account <your-account>
```

## 2. Set the values and select the project

Replace the values in the first five lines.

```powershell
$ProjectId  = '<project-id>'       # Google Cloud project ID, not the display name
$Repo       = '<owner>/<name>'     # GitHub repository, exactly as GitHub shows it
$SaName     = 'github-actions-tests'
$PoolId     = 'github'
$ProviderId = 'github-repo'

gcloud config set project $ProjectId

$ProjectNumber = gcloud projects describe $ProjectId --format='value(projectNumber)'
$Sa = "$SaName@$ProjectId.iam.gserviceaccount.com"

gcloud config list
"Project number: $ProjectNumber"
"Service account: $Sa"
```

Check the output before you continue:

- `gcloud config list` shows your account and `project = <project-id>`.
- `Project number` is not empty. If it is empty, the project ID is wrong or your account cannot see the project.

`$Repo` must be `Owner/Name` with no `https://github.com/` prefix, and it is case-sensitive. For this repository it is `Particular/NServiceBus.Transport.GooglePubSub`. GitHub's token names the repository in that form. If `$Repo` does not match it exactly, authentication succeeds but the tests fail with `Permission 'iam.serviceAccounts.getAccessToken' denied`.

If you work with more than one Google Cloud project, create a named configuration before step 1 with `gcloud config configurations create <name>`. Run `gcloud config configurations activate <name>` to return to it later.

## 3. Enable the APIs

```powershell
gcloud services enable pubsub.googleapis.com iam.googleapis.com iamcredentials.googleapis.com sts.googleapis.com cloudresourcemanager.googleapis.com
```

Workload Identity Federation uses the IAM Credentials and Security Token Service APIs to exchange the GitHub token for Google credentials. The dead-letter topic acceptance test uses the Resource Manager API to read the project number.

## 4. Create the service account and grant it roles

```powershell
gcloud iam service-accounts create $SaName --display-name='GitHub Actions tests'

gcloud projects add-iam-policy-binding $ProjectId `
  --member="serviceAccount:$Sa" `
  --role='roles/pubsub.admin'

gcloud projects add-iam-policy-binding $ProjectId `
  --member="serviceAccount:$Sa" `
  --role='roles/browser'
```

Pub/Sub Admin lets the tests create and delete topics and subscriptions and set their IAM policies. Browser lets the dead-letter topic acceptance test read the project number.

## 5. Create the workload identity pool and the GitHub provider

```powershell
gcloud iam workload-identity-pools create $PoolId `
  --location=global `
  --display-name='GitHub Actions'

gcloud iam workload-identity-pools providers create-oidc $ProviderId `
  --location=global `
  --workload-identity-pool=$PoolId `
  --issuer-uri='https://token.actions.githubusercontent.com' `
  --attribute-mapping='google.subject=assertion.sub,attribute.repository=assertion.repository' `
  --attribute-condition="assertion.repository=='$Repo'"
```

The attribute condition makes the provider reject tokens from every other repository.

## 6. Let the repository use the service account

```powershell
gcloud iam service-accounts add-iam-policy-binding $Sa `
  --role='roles/iam.workloadIdentityUser' `
  --member="principalSet://iam.googleapis.com/projects/$ProjectNumber/locations/global/workloadIdentityPools/$PoolId/attribute.repository/$Repo"
```

## 7. Check the setup

```powershell
gcloud iam service-accounts get-iam-policy $Sa

gcloud iam workload-identity-pools providers describe $ProviderId `
  --location=global --workload-identity-pool=$PoolId `
  --format='value(name,attributeCondition)'
```

- The `roles/iam.workloadIdentityUser` member ends in `/attribute.repository/<owner>/<name>`.
- The attribute condition names your repository.

IAM changes can take a few minutes to take effect. A CI run that starts right after this step can still be denied.

## 8. Set the GitHub Actions variables

The workflow reads three repository variables. None of them is secret, so they are variables, not secrets.

```powershell
gh auth login

$Provider = gcloud iam workload-identity-pools providers describe $ProviderId `
  --location=global --workload-identity-pool=$PoolId --format='value(name)'

gh variable set GOOGLE_CLOUD_PROJECT           --repo $Repo --body $ProjectId
gh variable set GCP_WORKLOAD_IDENTITY_PROVIDER --repo $Repo --body $Provider
gh variable set GCP_SERVICE_ACCOUNT            --repo $Repo --body $Sa

gh variable list --repo $Repo
```

Skip `gh auth login` if the GitHub CLI is already signed in.

| Variable | Value | Example |
|---|---|---|
| `GOOGLE_CLOUD_PROJECT` | Project ID | `my-pubsub-tests` |
| `GCP_WORKLOAD_IDENTITY_PROVIDER` | Full provider name | `projects/123456789012/locations/global/workloadIdentityPools/github/providers/github-repo` |
| `GCP_SERVICE_ACCOUNT` | Service account email | `github-actions-tests@my-pubsub-tests.iam.gserviceaccount.com` |

To set the variables in the browser instead, open the repository's **Settings > Secrets and variables > Actions > Variables** and add each one as a repository variable.

The workflow needs `permissions: id-token: write` to request the GitHub token. `.github/workflows/ci.yml` sets it.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Tests fail with `Permission 'iam.serviceAccounts.getAccessToken' denied` | The step 6 member does not match the repository exactly: it has a URL prefix, different letter case, or the wrong project number. Or the binding is only a few minutes old. Check with step 7. |
| The authentication step fails with `invalid_grant` or an audience error | `GCP_WORKLOAD_IDENTITY_PROVIDER` is wrong, or the provider's attribute condition does not name this repository. |
| A command in steps 3 to 6 fails with `NOT_FOUND` or a permission error | The Google Cloud CLI uses the wrong project or account. Run `gcloud config list`, then repeat steps 1 and 2. |
| A command fails with `ALREADY_EXISTS` when you run the steps again | The resource exists. Skip that command and continue. |
| Pub/Sub calls fail with 403 after authentication succeeds | The service account does not have `roles/pubsub.admin` on the project. Repeat step 4. |
| The dead-letter topic acceptance test fails with 403 from `cloudresourcemanager.googleapis.com` | The Resource Manager API is not enabled, or the service account does not have `roles/browser`. Repeat steps 3 and 4. |
