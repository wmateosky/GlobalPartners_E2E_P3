#!/bin/bash
# Run the Streamlit dashboard on a small EC2 server. Use in AWS CloudShell:
#   bash deploy_dashboard.sh YOUR_PC_IP
# Safe to rerun: it reuses what exists and updates dashboard.py and the allowed IP.
set -euo pipefail
export AWS_DEFAULT_REGION=us-east-1 AWS_PAGER=""
BUCKET=globalpartners-pipeline-dea
NAME=globalpartners-dashboard

MY_IP=${1:-}
if ! [[ $MY_IP =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]] || [[ $MY_IP == 0.0.0.0 ]]; then
  echo "Usage: bash deploy_dashboard.sh YOUR_PC_IP   (open https://checkip.amazonaws.com in your PC's browser)"; exit 1
fi
[[ -f dashboard.py ]] || { echo "Upload dashboard.py to CloudShell first."; exit 1; }

echo "1/4 Uploading dashboard.py to S3"
aws s3 cp dashboard.py "s3://$BUCKET/scripts/dashboard.py" --only-show-errors

echo "2/4 Setting up permissions (read gold tables, run Athena queries)"
if ! aws iam get-role --role-name $NAME >/dev/null 2>&1; then
  aws iam create-role --role-name $NAME --assume-role-policy-document \
    '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}' >/dev/null
fi
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
GLUE="arn:aws:glue:us-east-1:$ACCOUNT"
aws iam put-role-policy --role-name $NAME --policy-name read-gold --policy-document "{
  \"Version\":\"2012-10-17\",\"Statement\":[
  {\"Effect\":\"Allow\",\"Action\":[\"athena:StartQueryExecution\",\"athena:GetQueryExecution\"],
   \"Resource\":\"arn:aws:athena:us-east-1:$ACCOUNT:workgroup/primary\"},
  {\"Effect\":\"Allow\",\"Action\":[\"glue:GetDatabase\",\"glue:GetTable\",\"glue:GetTables\",\"glue:GetPartition\",\"glue:GetPartitions\"],
   \"Resource\":[\"$GLUE:catalog\",\"$GLUE:database/default\",\"$GLUE:database/globalpartners\",\"$GLUE:table/globalpartners/*\"]},
  {\"Effect\":\"Allow\",\"Action\":[\"s3:ListBucket\",\"s3:GetBucketLocation\"],\"Resource\":\"arn:aws:s3:::$BUCKET\"},
  {\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",
   \"Resource\":[\"arn:aws:s3:::$BUCKET/gold/*\",\"arn:aws:s3:::$BUCKET/scripts/dashboard.py\"]},
  {\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\",\"s3:PutObject\"],\"Resource\":\"arn:aws:s3:::$BUCKET/athena-results/*\"}]}"
if ! aws iam get-instance-profile --instance-profile-name $NAME >/dev/null 2>&1; then
  aws iam create-instance-profile --instance-profile-name $NAME >/dev/null
  aws iam add-role-to-instance-profile --instance-profile-name $NAME --role-name $NAME
  sleep 15   # new permissions take a few seconds to become usable
fi

echo "3/4 Allowing only $MY_IP to open the dashboard"
VPC=$(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
SG=$(aws ec2 describe-security-groups --filters Name=group-name,Values=$NAME Name=vpc-id,Values="$VPC" \
     --query 'SecurityGroups[0].GroupId' --output text)
if [[ $SG == None ]]; then
  SG=$(aws ec2 create-security-group --group-name $NAME --description "Streamlit dashboard" --vpc-id "$VPC" \
       --query GroupId --output text)
fi
for OLD in $(aws ec2 describe-security-groups --group-ids "$SG" \
             --query 'SecurityGroups[0].IpPermissions[?FromPort==`80`].IpRanges[].CidrIp' --output text); do
  [[ $OLD == "$MY_IP/32" ]] || aws ec2 revoke-security-group-ingress --group-id "$SG" --protocol tcp --port 80 --cidr "$OLD" >/dev/null
done
aws ec2 authorize-security-group-ingress --group-id "$SG" --protocol tcp --port 80 --cidr "$MY_IP/32" >/dev/null 2>&1 || true

echo "4/4 Starting the server"
ID=$(aws ec2 describe-instances --filters Name=tag:Name,Values=$NAME \
     Name=instance-state-name,Values=pending,running,stopping,stopped \
     --query 'Reservations[0].Instances[0].InstanceId' --output text)
if [[ $ID == None ]]; then
  cat > /tmp/dashboard_setup.sh <<SETUP
#!/bin/bash
dnf install -y python3.12 python3.12-pip
python3.12 -m venv /opt/dash
/opt/dash/bin/pip install streamlit plotly boto3
cat > /etc/systemd/system/dashboard.service <<'UNIT'
[Unit]
After=network-online.target
Wants=network-online.target
[Service]
User=ec2-user
WorkingDirectory=/home/ec2-user
AmbientCapabilities=CAP_NET_BIND_SERVICE
ExecStartPre=/usr/bin/aws s3 cp s3://$BUCKET/scripts/dashboard.py /home/ec2-user/dashboard.py --region us-east-1
ExecStart=/opt/dash/bin/streamlit run dashboard.py --server.port 80 --server.address 0.0.0.0 --server.headless true --browser.gatherUsageStats false
Restart=always
RestartSec=10
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now dashboard
SETUP
  ID=$(aws ec2 run-instances --instance-type t3.small \
       --image-id resolve:ssm:/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 \
       --iam-instance-profile Name=$NAME --security-group-ids "$SG" \
       --metadata-options HttpTokens=required --user-data file:///tmp/dashboard_setup.sh \
       --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=$NAME}]" \
       --query 'Instances[0].InstanceId' --output text)
else
  STATE=$(aws ec2 describe-instances --instance-ids "$ID" --query 'Reservations[0].Instances[0].State.Name' --output text)
  if [[ $STATE == running || $STATE == pending ]]; then
    aws ec2 wait instance-running --instance-ids "$ID"
    aws ec2 reboot-instances --instance-ids "$ID"      # picks up the new dashboard.py
  else
    [[ $STATE == stopping ]] && aws ec2 wait instance-stopped --instance-ids "$ID"
    aws ec2 start-instances --instance-ids "$ID" >/dev/null
  fi
fi
aws ec2 wait instance-running --instance-ids "$ID"
IP=$(aws ec2 describe-instances --instance-ids "$ID" --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)

cat <<DONE

Dashboard:  http://$IP     (wait about 5 minutes the first time; use http, not https)
Stop it:    aws ec2 stop-instances --region us-east-1 --instance-ids $ID
Start it:   run this script again. The address changes each time.
DONE
