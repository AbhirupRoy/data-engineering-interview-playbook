# AWS Glue VPC ENI Cleanup, IAM Roles, and CloudFormation Lifecycle

<a id="q-aws-glue-003"></a>
## Q-AWS-GLUE-003 — The Glue Job That Would Not Let Go of Its VPC IP Addresses

**Difficulty:** Expert | **Type:** Production incident, IAM diagnosis, CloudFormation lifecycle, VPC networking

### Candidate scenario

Your team deploys short-lived AWS Glue Spark ETL jobs through CloudFormation. Each job uses a Glue connection to reach a private JDBC database in a VPC. Glue creates elastic network interfaces (ENIs) in the selected subnet for the job's network access. Those ENIs consume subnet IP addresses.

The deployment pipeline creates and deletes CloudFormation stacks rapidly to support parallel testing. The template does not set `AWS::Glue::Job.Name`, so CloudFormation assigns a generated physical name. A stack is deleted and another is created almost immediately.

One day, new Glue job runs begin failing with subnet IP exhaustion. You find ENIs from previous Glue runs still present. The team says:

> "The old stack was deleted. The new job got a different generated name. The IAM role was associated with the old job name, so it did not recognize the new Glue job and could not delete the old job. The old job's ENIs therefore remained attached and consumed the subnet IPs."

You are the senior engineer called into the incident. **Do not accept the team's explanation at face value.** It may contain more than one failure, and it may confuse Glue job-definition deletion with EC2 network-interface cleanup.

### Your task

Explain what you think happened, what you would challenge in the team's explanation, and how you would prove the root cause before changing IAM or CloudFormation.

Address these areas:

1. Draw the lifecycle: CloudFormation creates the job definition; Glue starts a run; Glue creates ENIs; the run terminates; ENIs are cleaned up; CloudFormation later deletes the job definition. Identify the principal responsible for each operation.
2. Does omitting `AWS::Glue::Job.Name` itself prevent ENI deletion? Explain the difference between a generated Glue physical name, `glue:DeleteJob`, and `ec2:DeleteNetworkInterface`.
3. Which permissions belong to the CloudFormation deployment/execution role, and which belong to the Glue job execution role?
4. What happens if a job execution role can create and describe ENIs but cannot delete them?
5. How would you distinguish an IAM authorization failure from normal asynchronous ENI cleanup delay?
6. What CloudTrail events, CloudFormation stack events, Glue job-run details, IAM policies, and EC2 ENI attributes would you inspect?
7. How would rapid stack deletion/recreation, active runs, role replacement, and concurrent jobs make the incident worse?
8. Would you use a fixed job name, generated name, or bounded wildcard policy? Defend your choice.
9. Design a safe recovery and redeployment process. Would you manually delete the ENIs?
10. What monitoring and deployment guardrails would prevent recurrence?

### Deliberately flawed CloudFormation example

The following is a teaching example containing **two independent defects**. It is intentionally not production-ready.

- The Glue job name is omitted, so CloudFormation generates its physical name.
- The execution role can create and describe ENIs but is missing `ec2:DeleteNetworkInterface`.

The separate deployment-role policy shown after the template is also incorrectly scoped to a fixed job name, so it may not authorize deletion of a generated-name job. Notice that this is a different role and permission path from ENI cleanup.

```yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: Deliberately flawed Glue VPC job example

Parameters:
  GlueConnectionName:
    Type: String
  ScriptLocation:
    Type: String

Resources:
  GlueExecutionRole:
    Type: AWS::IAM::Role
    Properties:
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal:
              Service: glue.amazonaws.com
            Action: sts:AssumeRole
      Policies:
        - PolicyName: IncompleteGlueVpcPermissions
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Effect: Allow
                Action:
                  - ec2:CreateNetworkInterface
                  - ec2:DescribeNetworkInterfaces
                  - ec2:DescribeSubnets
                  - ec2:DescribeSecurityGroups
                Resource: '*'
              - Effect: Allow
                Action:
                  - s3:GetObject
                  - s3:PutObject
                Resource: arn:aws:s3:::example-data-bucket/*

  GlueJob:
    Type: AWS::Glue::Job
    Properties:
      # BUG 1: Name is omitted; CloudFormation generates the physical name.
      Role: !GetAtt GlueExecutionRole.Arn
      GlueVersion: '5.0'
      WorkerType: G.1X
      NumberOfWorkers: 2
      Command:
        Name: glueetl
        ScriptLocation: !Ref ScriptLocation
        PythonVersion: '3'
      Connections:
        Connections:
          - !Ref GlueConnectionName
```

Example of the **separate, flawed deployment-role policy** (not an inline policy for the Glue execution role):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["glue:GetJob", "glue:DeleteJob"],
      "Resource": "arn:aws:glue:REGION:ACCOUNT_ID:job/orders-etl-prod"
    }
  ]
}
```

### Interviewer instruction

Do not reveal the answer or the two defects initially. Ask the candidate to reason aloud, draw the identity/permission boundaries, and request the evidence they would collect. If they immediately blame the generated job name for ENI deletion, probe whether they understand that Glue job deletion and EC2 ENI deletion are separate API operations.

**Answer:** [Detailed diagnosis, corrected CloudFormation template, IAM policy separation, recovery, follow-ups and scoring rubric](../answers/05-glue-vpc-eni-cleanup-iam-cloudformation-answers.md#q-aws-glue-003)
