# AWS Glue Production Incident: Job Startup Failures and Resource Lifecycle

<a id="q-aws-glue-003"></a>
## Q-AWS-GLUE-003 — The Jobs That Suddenly Stopped Starting

**Difficulty:** Expert | **Type:** Open-ended production troubleshooting, IAM, CloudFormation, resource lifecycle

### Candidate scenario

Your team deploys short-lived AWS Glue Spark ETL jobs through CloudFormation. The jobs access a private JDBC data source. To support parallel testing, the deployment pipeline creates and deletes CloudFormation stacks rapidly. The template does not explicitly set `AWS::Glue::Job.Name`.

After several rounds of deployment and teardown, a new set of jobs that had previously run successfully starts failing during startup with infrastructure/resource-allocation errors. The failures are intermittent at first, then become frequent. Retrying the same job does not reliably help. The application code has not changed.

The platform team reports that the previous stacks were deleted and that the new jobs have different generated physical names. Someone proposes this explanation:

> "The IAM role was associated with the old job name. When CloudFormation created the next job with a different generated name, the role did not recognize it. The old job could not be deleted, so something from the old deployment is blocking the new one."

You are the senior engineer called into the incident. **You are not initially told which AWS resource is exhausted, which API call failed, or whether the team's IAM explanation is correct.** Start by asking for the evidence you need. Think aloud and explain how you would isolate the failing layer before changing the template or permissions.

### Your task

Explain your investigation from first principles. Do not jump straight to IAM or assume that the generated name is causal. State the first evidence you would request, the hypotheses you would test, and how you would prove the root cause.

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

### Optional diagnostic artifacts — reveal after the candidate's initial hypothesis

Do not show these artifacts in the opening minute. First ask the candidate what evidence they need. Then provide the following simplified CloudFormation template and deployment-role policy as an investigation artifact. Ask the candidate to review them without telling them what is wrong. The template is intentionally incomplete and is not production-ready.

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
      # No explicit Name property is configured.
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

Begin with only the scenario. Do not say subnet, IP exhaustion, ENI, network interface, `DeleteNetworkInterface`, or the expected IAM permission. Do not display the templates until the candidate has explained their initial investigation plan. If they focus on generated job names, ask: Which exact AWS API call do you believe is failing, and which principal makes it? If they mention networking, ask them to quantify capacity and explain the cleanup lifecycle. The aim is to see whether they independently discover the network-resource exhaustion path and distinguish it from job-definition deletion.

**Answer:** [Detailed diagnosis, corrected CloudFormation template, IAM policy separation, recovery, follow-ups and scoring rubric](../answers/05-glue-vpc-eni-cleanup-iam-cloudformation-answers.md#q-aws-glue-003)
