# AWS Glue — Interview Questions

<a id="q-aws-glue-001"></a>
## Q-AWS-GLUE-001 — Choose Between Glue DynamicFrames and Spark DataFrames; Secure the Job
**Ask it directly:** “You have semi-structured S3 records with inconsistent field types and optional columns. You need to normalize them, join reference data, and publish a stable Parquet contract. Would you use DynamicFrames, DataFrames, or both? Walk me through the boundary you would choose, how you resolve ambiguous types, and how you prevent schema drift or security gaps from reaching production.”

**Difficulty:** Advanced | **Type:** Design, implementation, and operational reasoning

A Glue ETL job ingests semi-structured records from S3. Sources sometimes contain inconsistent types, optional fields, and schema drift. The job must normalize records, join reference data, write curated Parquet, and protect data throughout processing.

Explain when you would use a Glue DynamicFrame versus a Spark DataFrame, how you would handle ambiguous types and schema evolution, and how you would secure the job's data, logs, catalog metadata, and connections.

**Progressive follow-ups**
1. What capabilities does a DynamicFrame provide for semi-structured or inconsistent records, and what does a Spark DataFrame provide?
2. What does ResolveChoice do? When would you cast, project, relationalize, or convert to a DataFrame?
3. What can be lost or made harder when converting between the abstractions?
4. How would you define and validate a stable output schema rather than allowing source drift to silently change the contract?
5. How do Glue job bookmarks relate to incremental processing, and why are they not a substitute for sink idempotency?
6. How would you protect S3 input/output, temporary directories, Glue connections, and catalog resources with least privilege?
7. Distinguish encryption at rest, encryption in transit, and client-side encryption. Where do KMS policies and key grants matter?
8. What sensitive information can leak through logs, metrics, arguments, or exception messages?
9. How would you test schema drift, malformed records, retries, partial writes, and replay?
10. What evidence would you use to tune worker type/count, partitions, and shuffle behavior?

**Answer:** [Read the detailed answer](../answers/01-aws-glue-answers.md#q-aws-glue-001)

<a id="q-aws-glue-002"></a>
## Q-AWS-GLUE-002 — Design a Service-Agnostic PySpark Job That Can Move from Glue to EMR
**Ask it directly:** “We must run this PySpark workload on Glue now, but may move it later to EMR on EC2 or EMR Serverless without rewriting the business transformations. Design the code and deployment boundary. Show me what remains reusable, what is Glue-specific, and how you preserve incremental correctness when Glue bookmarks are no longer available.”

**Difficulty:** Expert | **Type:** Architecture, portability, migration, and implementation

You are asked to build a PySpark ETL application on AWS Glue today. The organization may later run the same workload on an Amazon EMR persistent cluster or EMR Serverless because of workload duration, dependency, cost, operational, or platform requirements.

Design the application so that its transformation logic is not tightly coupled to AWS Glue. Explain where you would use Spark DataFrames versus Glue DynamicFrames, how you would structure the code, and what would need to change when moving execution platforms.

Your design must address source and sink access, schema contracts, incremental processing, configuration, dependencies, Spark/runtime compatibility, logging/metrics, security, testing, and deployment.

**Progressive follow-ups**
1. Which operations belong in a reusable PySpark core, and which belong in a Glue/EMR-specific entry point or adapter?
2. Would you use DynamicFrames throughout the application, convert immediately to DataFrames, or use a hybrid? Explain the trade-offs and where DynamicFrames genuinely add value.
3. If the Glue job uses DynamicFrame reads with `transformation_ctx` and job bookmarks, what happens when the same application runs on EMR? How would you preserve incremental correctness?
4. How would you handle Glue Data Catalog access, S3 paths, JDBC/Snowflake connectors, temporary directories, and credentials without embedding Glue assumptions in transformation functions?
5. How would you package the application and dependencies so that Glue, EMR on EC2, and EMR Serverless can run compatible releases?
6. Which Spark/Python/Java/Scala/connector compatibility checks are required before moving from a Glue runtime to an EMR release?
7. How would you test the same transformation logic locally and in both managed runtimes? Which tests must run in the actual target service?
8. What would you change for deployment, resource configuration, logging, metrics, retries, orchestration, and operational recovery?
9. A candidate proposes replacing every DynamicFrame with a DataFrame and claims the job is now portable. What important Glue-specific dependencies may still remain?
10. Define a migration acceptance plan proving output equivalence, incremental correctness, performance, cost, and rollback readiness.

**Answer:** [Read the detailed answer](../answers/01-aws-glue-answers.md#q-aws-glue-002)

<a id="q-aws-glue-003"></a>
## Q-AWS-GLUE-003 — The Glue Job That Would Not Let Go of Its VPC IP Addresses

**Difficulty:** Expert | **Type:** Production incident, IAM diagnosis, CloudFormation lifecycle, VPC networking

### Candidate scenario

Your team deploys short-lived AWS Glue Spark ETL jobs through CloudFormation. Each deployment creates a Glue job and associates it with a VPC connection so that the job can reach a private JDBC data source.

To support parallel testing, the deployment pipeline creates and deletes CloudFormation stacks rapidly. The template does **not** set the `AWS::Glue::Job.Name` property, so CloudFormation assigns a generated physical name to each job.

One deployment is deleted and another is created almost immediately. The new job does not start successfully. The subnet begins running short of available private IP addresses. Investigation shows that Glue-created elastic network interfaces (ENIs) from earlier runs are still visible in the subnet, and the cleanup path appears to have failed.

The team reports the following observations:

- The Glue job is associated with an IAM execution role that was also created or managed as part of the deployment pattern.
- Some IAM permissions are scoped to a specific Glue job name/ARN rather than to a stable application-level naming pattern.
- The newly created job has a different generated physical name from the previous deployment.
- Stack deletion/recreation happens quickly, and the deployment team assumes deleting a stack should immediately free all IP addresses used by its Glue runs.
- The team is unsure whether the failure is caused by the generated job name, the IAM role, CloudFormation resource deletion, Glue ENI cleanup, or simply delayed ENI release.

**You are the senior engineer called into the incident. Do not assume the team's explanation is correct. Diagnose it.**

Explain the sequence of events you believe is occurring, identify which assumptions you would challenge, and describe how you would prove the root cause before changing the template or IAM policy.

### Deliberately flawed CloudFormation example

This is a simplified diagnostic example, not a recommended deployment template. It intentionally omits the Glue job's explicit name and gives the execution role create/describe permissions without the corresponding ENI delete permission. It also shows a deployment permission scoped to a fixed job ARN even though the template does not create a predictably named job.

```yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: Deliberately flawed Glue job lifecycle example

Parameters:
  GlueConnectionName:
    Type: String
  ScriptLocation:
    Type: String
  DeploymentRoleName:
    Type: String
    Description: Existing role used by the CloudFormation deployment pipeline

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
        - PolicyName: GlueVpcPermissions-Incomplete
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
      # BUG: Name is omitted; CloudFormation generates the physical job name.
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

  # This policy is attached to the deployment principal, NOT the Glue
  # runtime execution role. The fixed name may not match the generated job.
  DeploymentGlueDeletePolicy:
    Type: AWS::IAM::Policy
    Properties:
      PolicyName: DeleteOnlyExpectedGlueJob
      Roles:
        - !Ref DeploymentRoleName
      PolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Action:
              - glue:DeleteJob
              - glue:GetJob
            Resource: !Sub arn:${AWS::Partition}:glue:${AWS::Region}:${AWS::AccountId}:job/orders-etl-prod
```

### Your investigation

1. Draw the lifecycle from CloudFormation deployment, Glue job definition creation, Glue job run, ENI creation, job completion/failure, ENI deletion, and stack deletion. Which actor performs each operation?
2. Does omitting `AWS::Glue::Job.Name` itself prevent Glue from deleting ENIs? Explain the difference between a generated Glue job physical name and the EC2 network-interface permissions used by the job execution role.
3. Which IAM role is responsible for what: the CloudFormation deployment/execution role, the Glue job execution role, and the Glue service principal? Which role needs `glue:DeleteJob`, and which role needs `ec2:DeleteNetworkInterface`?
4. Why is a policy scoped to `job/orders-etl-prod` unsafe or insufficient if the job is created with a generated physical name? What would happen during stack deletion or replacement?
5. What happens if the Glue execution role can create an ENI but cannot delete it? Which CloudTrail events, Glue job states, EC2 network-interface descriptions/tags, and IAM denied events would you inspect?
6. Could the ENIs simply be awaiting asynchronous cleanup after a job run? How would you distinguish delayed cleanup from a persistent authorization failure?
7. What is the risk of deleting and recreating stacks rapidly while previous Glue runs are still active or cleaning up? Why is stack deletion not proof that every run's ENIs have already been released?
8. How would you design stable naming, IAM scoping, CloudFormation dependencies, role lifecycle, and stack teardown to avoid recurrence?
9. Would you use a wildcard Glue job ARN? If so, where and with what boundary conditions? What least-privilege alternative would you choose?
10. What alarms, subnet IP headroom checks, deployment serialization/locking, cleanup verification, and runbook steps would you add?

### Candidate deliverable

Give the interviewer:
- Your most likely root-cause hypotheses, ranked.
- The exact IAM principal and API action you believe failed.
- The evidence you would collect before making a change.
- A corrected CloudFormation/IAM design.
- A safe recovery and redeployment plan that does not manually delete an ENI still attached to an active Glue run.

**Answer:** [Read the detailed diagnosis, corrected template, IAM separation, recovery plan, and follow-up answers](../answers/01-aws-glue-answers.md#q-aws-glue-003)
