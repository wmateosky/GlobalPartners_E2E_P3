#!/bin/bash
# Step 9: create alerts, the Step Functions pipeline, and a daily schedule (left DISABLED).
# Run in AWS CloudShell from the repo folder:
#   bash orchestration/setup_automation.sh you@example.com [github-owner/repo-name]
# The optional GitHub repo creates the role that GitHub Actions uses to deploy (no keys stored).
# Safe to rerun.
set -euo pipefail
export AWS_DEFAULT_REGION=us-east-1 AWS_PAGER=""
BUCKET=globalpartners-pipeline-dea
JOBS=(globalpartners-ingest globalpartners-clean globalpartners-metrics)
EMAIL=${1:-}; REPO=${2:-}
[[ $EMAIL == *@*.* ]] || { echo "Usage: bash orchestration/setup_automation.sh you@example.com [owner/repo]"; exit 1; }
DIR=$(cd "$(dirname "$0")" && pwd)
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
ARN="arn:aws:%s:us-east-1:$ACCOUNT"
GLUE=$(printf "$ARN" glue)

role() {   # role NAME SERVICE_OR_TRUST_JSON
  local trust=$2
  [[ $trust == {* ]] || trust="{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Service\":\"$2\"},\"Action\":\"sts:AssumeRole\"}]}"
  if aws iam get-role --role-name "$1" >/dev/null 2>&1; then
    aws iam update-assume-role-policy --role-name "$1" --policy-document "$trust"
  else
    aws iam create-role --role-name "$1" --assume-role-policy-document "$trust" >/dev/null
  fi
  aws iam get-role --role-name "$1" --query Role.Arn --output text
}

echo "1/4 Failure alerts (SNS)"
TOPIC=$(aws sns create-topic --name globalpartners-alerts --query TopicArn --output text)
if ! aws sns list-subscriptions-by-topic --topic-arn "$TOPIC" --query 'Subscriptions[].Endpoint' --output text | grep -qw "$EMAIL"; then
  aws sns subscribe --topic-arn "$TOPIC" --protocol email --notification-endpoint "$EMAIL" >/dev/null
  echo "    Check $EMAIL and click 'Confirm subscription', or you won't get alerts."
fi

echo "2/4 Step Functions pipeline"
JOB_ARNS=$(printf "\"$GLUE:job/%s\"," "${JOBS[@]}"); JOB_ARNS=${JOB_ARNS%,}
SFN_ROLE=$(role globalpartners-stepfunctions states.amazonaws.com)
aws iam put-role-policy --role-name globalpartners-stepfunctions --policy-name run-pipeline --policy-document "{
 \"Version\":\"2012-10-17\",\"Statement\":[
 {\"Effect\":\"Allow\",\"Action\":[\"glue:StartJobRun\",\"glue:GetJobRun\",\"glue:GetJobRuns\",\"glue:BatchStopJobRun\"],\"Resource\":[$JOB_ARNS]},
 {\"Effect\":\"Allow\",\"Action\":[\"athena:StartQueryExecution\",\"athena:GetQueryExecution\",\"athena:GetQueryResults\",\"athena:StopQueryExecution\"],\"Resource\":\"$(printf "$ARN" athena):workgroup/primary\"},
 {\"Effect\":\"Allow\",\"Action\":[\"glue:GetDatabase\",\"glue:GetTable\",\"glue:GetPartitions\"],\"Resource\":[\"$GLUE:catalog\",\"$GLUE:database/globalpartners\",\"$GLUE:table/globalpartners/*\"]},
 {\"Effect\":\"Allow\",\"Action\":[\"s3:ListBucket\",\"s3:GetBucketLocation\"],\"Resource\":\"arn:aws:s3:::$BUCKET\"},
 {\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::$BUCKET/gold/*\"},
 {\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\",\"s3:PutObject\"],\"Resource\":\"arn:aws:s3:::$BUCKET/athena-results/*\"},
 {\"Effect\":\"Allow\",\"Action\":\"sns:Publish\",\"Resource\":\"$TOPIC\"}]}"
DEF=$(sed -e "s|\${BUCKET}|$BUCKET|g" -e "s|\${TOPIC_ARN}|$TOPIC|g" "$DIR/pipeline.asl.json")
SM_ARN="$(printf "$ARN" states):stateMachine:globalpartners-pipeline"
if aws stepfunctions describe-state-machine --state-machine-arn "$SM_ARN" >/dev/null 2>&1; then
  aws stepfunctions update-state-machine --state-machine-arn "$SM_ARN" --definition "$DEF" --role-arn "$SFN_ROLE" >/dev/null
else
  for i in 1 2 3 4 5 6; do   # a new role can take a few seconds to become usable
    aws stepfunctions create-state-machine --name globalpartners-pipeline --definition "$DEF" \
      --role-arn "$SFN_ROLE" --type STANDARD >/dev/null 2>&1 && break
    [[ $i == 6 ]] && { echo "Could not create the state machine. Rerun this script."; exit 1; }; sleep 10
  done
fi

echo "3/4 Daily schedule, 6:31 AM Eastern (created DISABLED)"
SCH_ROLE=$(role globalpartners-scheduler scheduler.amazonaws.com)
aws iam put-role-policy --role-name globalpartners-scheduler --policy-name start-pipeline --policy-document \
  "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"states:StartExecution\",\"Resource\":\"$SM_ARN\"}]}"
SCHED=(--name globalpartners-daily --schedule-expression "cron(31 6 * * ? *)" --schedule-expression-timezone America/New_York
       --flexible-time-window Mode=OFF --state DISABLED
       --target "{\"Arn\":\"$SM_ARN\",\"RoleArn\":\"$SCH_ROLE\",\"Input\":\"{\\\"days_back\\\":\\\"3\\\"}\"}")
for i in 1 2 3 4 5 6; do
  { aws scheduler update-schedule "${SCHED[@]}" || aws scheduler create-schedule "${SCHED[@]}"; } >/dev/null 2>&1 && break
  [[ $i == 6 ]] && { echo "Could not create the schedule. Rerun this script."; exit 1; }; sleep 10
done

echo "4/4 GitHub Actions deploy role"
if [[ -n $REPO ]]; then
  [[ $REPO =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] || { echo "    Repo must look like owner/name"; exit 1; }
  OIDC="arn:aws:iam::$ACCOUNT:oidc-provider/token.actions.githubusercontent.com"
  aws iam get-open-id-connect-provider --open-id-connect-provider-arn "$OIDC" >/dev/null 2>&1 || \
    aws iam create-open-id-connect-provider --url https://token.actions.githubusercontent.com \
      --client-id-list sts.amazonaws.com --thumbprint-list 6938fd4d98bab03faadb97b34396831e3780aea1 >/dev/null
  GH_ROLE=$(role globalpartners-github-deploy "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Federated\":\"$OIDC\"},\"Action\":\"sts:AssumeRoleWithWebIdentity\",\"Condition\":{\"StringEquals\":{\"token.actions.githubusercontent.com:aud\":\"sts.amazonaws.com\",\"token.actions.githubusercontent.com:sub\":\"repo:$REPO:ref:refs/heads/main\"}}}]}")
  aws iam put-role-policy --role-name globalpartners-github-deploy --policy-name deploy --policy-document "{
   \"Version\":\"2012-10-17\",\"Statement\":[
   {\"Effect\":\"Allow\",\"Action\":\"s3:PutObject\",\"Resource\":\"arn:aws:s3:::$BUCKET/scripts/*\"},
   {\"Effect\":\"Allow\",\"Action\":[\"glue:GetJob\",\"glue:UpdateJob\"],\"Resource\":[$JOB_ARNS]},
   {\"Effect\":\"Allow\",\"Action\":\"iam:PassRole\",\"Resource\":\"arn:aws:iam::$ACCOUNT:role/globalpartners-glue-role\"},
   {\"Effect\":\"Allow\",\"Action\":[\"states:DescribeStateMachine\",\"states:UpdateStateMachine\"],\"Resource\":\"$SM_ARN\"},
   {\"Effect\":\"Allow\",\"Action\":\"iam:PassRole\",\"Resource\":\"$SFN_ROLE\"},
   {\"Effect\":\"Allow\",\"Action\":\"sns:ListTopics\",\"Resource\":\"*\"}]}"
  echo "    In GitHub: Settings > Secrets and variables > Actions > Variables, add AWS_DEPLOY_ROLE_ARN = $GH_ROLE"
else
  echo "    Skipped. Rerun with your GitHub repo (owner/name) to create it."
fi

cat <<DONE

Done.
Run it now:     Step Functions > globalpartners-pipeline > Start execution, input {"days_back":"3"}
                (start the RDS database and create the Secrets Manager VPC endpoint first)
Turn on daily:  aws scheduler update-schedule ... --state ENABLED, or EventBridge > Schedules > globalpartners-daily > Enable
DONE
