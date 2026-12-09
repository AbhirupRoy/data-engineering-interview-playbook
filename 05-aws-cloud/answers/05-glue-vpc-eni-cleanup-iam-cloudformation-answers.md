# AWS Glue Production Incident — Detailed Interviewer Answer

<a id="q-aws-glue-003"></a>
## Q-AWS-GLUE-003 — The Jobs That Suddenly Stopped Starting

[Back to question](../questions/05-glue-vpc-eni-cleanup-iam-cloudformation.md#q-aws-glue-003)

### 1. Start by challenging the incident explanation

The team's explanation combines two distinct resource lifecycles:

1. **Glue job definition lifecycle:** CloudFormation creates, updates/replaces, and deletes the Glue job definition. The identity performing CloudFormation operations is the stack caller or configured CloudFormation service role. That identity needs the relevant Glue control-plane permissions and `iam:PassRole` for the job execution role.
2. **Glue run and ENI lifecycle:** A Glue job using a VPC connection creates ENIs in the configured subnet. The Glue job execution role needs the EC2 permissions required by Glue's VPC setup and cleanup, including `ec2:CreateNetworkInterface`, `ec2:DescribeNetworkInterfaces`, and `ec2:DeleteNetworkInterface` (plus other documented describe permissions as applicable).

**A generated Glue job name does not, by itself, prevent EC2 ENI deletion.** EC2 authorizes `ec2:DeleteNetworkInterface` against the ENI and applicable IAM conditions/resource context; it is not authorized against the Glue job ARN. A generated name can, however, break a separate deployment policy that scopes `glue:DeleteJob` to a fixed Glue job ARN. That can cause CloudFormation job-resource deletion to fail. It does not prove why a completed run's ENI remains.

The incident may therefore contain two independent defects:
- Deployment identity cannot delete a Glue job definition because the physical job name does not match its resource ARN policy.
- Glue execution role cannot delete a job-created ENI because the EC2 delete permission is missing or denied.

Do not conflate these. Confirm the actual denied API action and principal using CloudTrail.

### 2. Identity and permission boundary

| Actor / role | Responsibility | Typical relevant permissions |
|---|---|---|
| CloudFormation deployment identity or configured stack service role | Create/update/delete stack resources, including Glue job definition and IAM resources | CloudFormation permissions, `glue:CreateJob`, `glue:UpdateJob`, `glue:DeleteJob`, relevant `iam:PassRole`, and IAM permissions if it manages roles |
| Glue job execution role | Runtime access used by the job; includes Glue VPC ENI lifecycle permissions | `ec2:CreateNetworkInterface`, `ec2:DescribeNetworkInterfaces`, `ec2:DeleteNetworkInterface`, data/catalog/KMS/secrets permissions actually needed |
| Glue service principal | Assumes the execution role and orchestrates the managed Glue job | The execution role trust policy must allow `glue.amazonaws.com` to assume it |

The job execution role is not normally the role CloudFormation uses to call `glue:DeleteJob`. Likewise, granting `glue:DeleteJob` to the job execution role does not fix a missing EC2 ENI delete permission.

### 3. Corrected CloudFormation example

This example makes the job name stable and includes the ENI lifecycle permissions in the Glue execution role. The template is a focused teaching reference, not a complete production stack. Add the actual S3 script/data/temp paths, KMS, Secrets Manager, catalog, logging, and connection requirements. Validate with `cfn-lint` and deploy in a non-production account before production use.

```yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: Glue VPC job with stable name and ENI lifecycle permissions

Parameters:
  Environment:
    Type: String
    AllowedPattern: '^[a-z0-9-]+$'
  ApplicationName:
    Type: String
    AllowedPattern: '^[a-z0-9-]+$'
  GlueConnectionName:
    Type: String
  ScriptLocation:
    Type: String

Resources:
  GlueExecutionRole:
    Type: AWS::IAM::Role
    Properties:
      RoleName: !Sub ${Environment}-${ApplicationName}-glue-execution
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal:
              Service: glue.amazonaws.com
            Action: sts:AssumeRole
      Policies:
        - PolicyName: GlueVpcEniLifecycle
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Sid: GlueVpcNetworkInterfaceLifecycle
                Effect: Allow
                Action:
                  - ec2:CreateNetworkInterface
                  - ec2:DeleteNetworkInterface
                  - ec2:DescribeNetworkInterfaces
                  - ec2:DescribeSubnets
                  - ec2:DescribeSecurityGroups
                  - ec2:DescribeVpcAttribute
                  - ec2:DescribeVpcEndpoints
                  - ec2:DescribeRouteTables
                Resource: '*'
              - Sid: ReadJobScript
                Effect: Allow
                Action:
                  - s3:GetObject
                Resource: !Sub arn:${AWS::Partition}:s3:::example-artifacts-${AWS::AccountId}/glue/*

  GlueJob:
    Type: AWS::Glue::Job
    Properties:
      # Stable physical name makes job ARN scoping and operations predictable.
      Name: !Sub ${Environment}-${ApplicationName}-orders-etl
      Role: !GetAtt GlueExecutionRole.Arn
      GlueVersion: '6.1'
      WorkerType: G.1X
      NumberOfWorkers: 2
      ExecutionProperty:
        MaxConcurrentRuns: 1
      Command:
        Name: glueetl
        ScriptLocation: !Ref ScriptLocation
        PythonVersion: '3'
      Connections:
        Connections:
          - !Ref GlueConnectionName
      Tags:
        Application: !Ref ApplicationName
        Environment: !Ref Environment
        ManagedBy: CloudFormation

Outputs:
  GlueJobName:
    Value: !Ref GlueJob
  GlueExecutionRoleArn:
    Value: !GetAtt GlueExecutionRole.Arn
```


**Runtime note (current as of 9 December 2026):** The example uses Glue 6.1, which runs Spark 4.1.3 and Python 3.14 on Java 17. The template explicitly selects `G.1X` (x86); Glue 6.1 new Spark jobs that omit `WorkerType` default to Graviton/arm64. If using `.GRAVITON` workers, rebuild and test native wheels/JNI libraries for arm64. Confirm regional availability and the target account's supported configuration before deployment. This example is still a teaching template and has not been deployed or validated in a live account.

The role is referenced by the job, so CloudFormation infers the dependency and creates the role before the job. Because the ENI policy is inline in the role, it is present as part of that role resource. If permissions are supplied by a separate `AWS::IAM::Policy` resource, add an explicit dependency from the Glue job to that policy to ensure it is attached before job use.

The example uses `Resource: "*"` for the EC2 network-interface actions because that is how AWS's documented Glue VPC permission examples commonly express these permissions. Do not assume that a narrower resource ARN or tag condition is valid for every action; check the current EC2 service authorization reference and test the exact policy. The S3 example is illustrative and must be replaced with actual least-privilege paths and required bucket-level actions.

An explicit Glue job `Name` improves predictable IAM scoping and operations. It is not a fix for missing `ec2:DeleteNetworkInterface`. Also note that changing the CloudFormation `Name` property requires replacement; plan name changes as controlled migrations.

### 4. Correct deployment-role policy

The deployment identity needs Glue job-definition permissions and permission to pass the execution role. Example statements to incorporate into the CloudFormation deployment role (not a complete CloudFormation execution policy):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ManageExpectedGlueJob",
      "Effect": "Allow",
      "Action": [
        "glue:CreateJob",
        "glue:GetJob",
        "glue:UpdateJob",
        "glue:DeleteJob"
      ],
      "Resource": "arn:aws:glue:REGION:ACCOUNT_ID:job/ENV-APP-orders-etl"
    },
    {
      "Sid": "PassOnlyGlueExecutionRole",
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::ACCOUNT_ID:role/ENV-APP-glue-execution",
      "Condition": {
        "StringEquals": {
          "iam:PassedToService": "glue.amazonaws.com"
        }
      }
    }
  ]
}
```

Replace the placeholders with the actual partition, region, account, and names. The deployment role also needs the CloudFormation and supporting IAM permissions required by the stack.

If generated job names are intentionally retained, the deployment policy must authorize the actual generated-name pattern. A bounded prefix wildcard can be appropriate in some deployment designs, but it grants management authority over every matching job. Prefer stable names where possible; otherwise constrain the prefix, deployment role, account/region, stack ownership and review process. Do not grant unrestricted `glue:*` as a shortcut.

### 5. Prove the root cause

Collect evidence before changing policy:

1. **CloudTrail EC2 events:** Search for `DeleteNetworkInterface` around the Glue run end time. Record the principal/assumed-role session, ENI ID, timestamp, error code and error message. An access-denied/`UnauthorizedOperation` event identifies an authorization path to investigate. Also inspect `CreateNetworkInterface` and `DescribeNetworkInterfaces`.
2. **CloudTrail Glue events:** Inspect `CreateJob`, `UpdateJob`, `GetJob` and `DeleteJob`. Determine which identity called them and whether the resource ARN/name matches the deployment role's policy.
3. **CloudFormation stack events:** Identify the exact logical resource that failed and its status/reason. A `DELETE_FAILED` on the Glue job definition is not the same thing as a failed EC2 ENI deletion.
4. **Glue job runs:** Correlate job name, run ID, start/end time, retries, terminal state and concurrent runs. Ensure the run is no longer active or terminating.
5. **EC2 ENIs:** Inspect ENI ID, description, status, attachment, subnet, security groups, requester-managed/owner information and tags. Correlate each ENI with a run where possible.
6. **Effective IAM controls:** Inspect the execution role's attached/inline policies, permissions boundary, session policy, SCP and applicable endpoint policies. Separately inspect the CloudFormation deployment identity's Glue resource scope and `iam:PassRole`.
7. **Time series:** Compare job end times, successful/denied delete events, ENI disappearance and subnet available-IP counts.

A missing permission often produces a denied API event. Normal cleanup latency may instead show a later successful deletion and eventual ENI disappearance. AWS notes that ENI release timing can vary; a job reaching a terminal state or a stack deletion completing is not proof that every private IP has already become reusable.

### 6. Safe recovery and prevention

- Pause or throttle new deployments/runs if subnet free addresses are critically low.
- Identify active and terminating Glue runs; allow supported service cleanup to complete.
- Fix the execution role's missing/denied ENI permissions and, independently, fix deployment-role Glue resource scoping if `DeleteJob` is denied.
- Reconcile failed CloudFormation resources using stack events and Glue APIs. Do not assume an orphaned job definition or ENI has the same owner/lifecycle.
- Do not indiscriminately delete requester-managed ENIs manually. First prove the owning run/service is inactive and follow AWS-supported cleanup guidance.
- Serialize stack operations or use deployment locks when many ephemeral stacks share a small subnet or stable physical job name.
- Drain active runs before replacing/deleting execution roles. Keep a shared role outside ephemeral stacks if its lifecycle should outlive individual jobs; otherwise model dependencies and teardown explicitly.
- Use bounded polling on Glue run state, ENI inventory and subnet free-IP count rather than a fixed sleep as proof of cleanup.
- Add alarms for subnet available IPs, ENI count, Glue concurrent runs, failed job starts and cleanup latency.
- Maintain subnet IP headroom and review concurrency/connection design. More subnets can add capacity but do not repair missing IAM permissions.

### 7. Follow-up answers

1. **Lifecycle actors:** CloudFormation's deployment identity manages the job definition and IAM resources. Glue assumes the job execution role for runtime operations, including required ENI permissions. Keep these identities distinct.
2. **Does generated Name block ENI deletion?** No, not directly. It can break a fixed-ARN `glue:DeleteJob` policy; EC2 ENI deletion is a separate authorization operation.
3. **Which role needs which permission?** Deployment identity: Glue control-plane operations and `iam:PassRole`. Execution role: runtime data access and Glue VPC ENI permissions. Trust policy: allow `glue.amazonaws.com`.
4. **Missing DeleteJob:** CloudFormation may fail to delete the job definition and the stack can enter a failed deletion state. This alone does not prove ENIs from completed runs remain.
5. **Missing DeleteNetworkInterface:** Glue may fail to release the ENI after the run. Look for denied EC2 API events and correlate the ENI ID.
6. **Delay versus denial:** Delay has eventual successful deletion; authorization failure has a denied event or persistent resource without successful deletion. Correlate principal and timestamps.
7. **Rapid replacement:** Old runs may still be terminating while new runs allocate ENIs. Stack resource deletion is not a synchronous guarantee of run cleanup.
8. **Naming:** Stable names simplify resource-level policies and operations. A bounded wildcard can support generated names but expands authority and must be constrained.
9. **Manual cleanup:** Never delete an ENI just because it looks old. Verify ownership, attachment and active-run status; follow service-supported cleanup procedures.
10. **Guardrails:** CloudTrail correlation, stack-event inspection, run-state polling, ENI inventory, subnet IP alarms, deployment locks and a documented cleanup runbook.

### Interviewer scoring rubric

- **Weak:** Blames the generated name as the direct cause of EC2 ENI deletion failure; says stack deletion instantly frees IPs; proposes manually deleting all ENIs.
- **Competent:** Knows Glue creates ENIs and identifies the need for `ec2:DeleteNetworkInterface`.
- **Strong:** Separates deployment identity from execution role, distinguishes `glue:DeleteJob` from ENI deletion, and requests CloudTrail evidence.
- **Exceptional:** Challenges the premise, understands asynchronous cleanup and CloudFormation dependency ordering, designs stable naming/least-privilege policies, and proposes safe recovery and subnet/deployment guardrails.

**Critical elimination signal:** The candidate cannot distinguish the Glue job-definition lifecycle from the EC2 ENI lifecycle, or cannot name which IAM principal and API action they would verify.

### Official references

- [AWS Glue — Set up network access to data stores](https://docs.aws.amazon.com/glue/latest/dg/start-connecting.html)
- [AWS Glue — Configure a VPC for your ETL job](https://docs.aws.amazon.com/glue/latest/dg/getting-started-vpc-config.html)
- [AWS re:Post — Resolve subnet free-address errors](https://repost.aws/knowledge-center/glue-specified-subnet-free-addresses)
- [AWS Glue — Configure job properties and job-run queuing limitations](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [AWS Glue 6.1 migration guide — runtime and Graviton changes](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-61.html)
- [AWS Glue — Create an IAM policy for the AWS Glue service](https://docs.aws.amazon.com/glue/latest/dg/create-service-policy.html)
- [AWS managed policy — AWSGlueServiceRole](https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AWSGlueServiceRole.html)
- [CloudFormation — AWS::Glue::Job](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html)
- [AWS Glue — Specifying resource ARNs](https://docs.aws.amazon.com/glue/latest/dg/glue-specifying-resource-arns.html)

### 8. What the AWS re:Post guidance adds — capacity is not only an IAM problem

The AWS re:Post article is important because it identifies several independent causes of the same startup symptom:

- The job's worker/DPU configuration may require more addresses than are currently available.
- Other workloads may consume addresses in the same subnet.
- Previous job-created network interfaces may not yet have been released.
- Network-interface cleanup is asynchronous in practical operation: AWS states that the Glue execution role calls `DeleteNetworkInterface` after a job completes, but release timing varies by system conditions. Rapidly submitting jobs can therefore produce temporary address pressure even when cleanup permissions are correct.
- AWS recommends comparing CloudTrail `DeleteNetworkInterface` event timestamps with Glue job end times to estimate the release delay in the environment.
- AWS Glue job queuing can help when resources are unavailable at job launch, but it has an important VPC-IP limitation: current Glue job-properties guidance says queuing is activated for an IP shortage detected at launch; if the shortage occurs after the driver starts while executors are being provisioned, the job fails rather than being queued. Queuing mitigates only some transient launch-time contention; it does **not** increase subnet capacity or fix cleanup/permissions problems.

The candidate should also know that DPU count is not a one-to-one substitute for network-interface count. Capacity must be reasoned about using the actual Glue worker type, number of workers, Glue version, concurrency, and other consumers of the subnet. Do not accept a simplistic statement such as 40 DPUs means 40 IPs without asking for the worker model and Glue version.

### 9. Strong investigation sequence expected from a senior candidate

1. **Establish the exact failure:** Capture the complete Glue error and startup phase from job-run details and CloudWatch logs. Distinguish an explicit `InsufficientFreeAddressesInSubnet` error from an ENI quota error, IAM denial, connection timeout, or Spark executor startup failure. Similar-looking symptoms can have different causes.
2. **Identify the connection's network placement:** Find the Glue connection attached to the job, its VPC/subnet/security groups, and the subnet's available IPv4 address count at the time of failure.
3. **Quantify demand:** For every affected job, calculate approximate concurrent worker-side address demand using its Glue version, worker type, number of workers, and maximum concurrent runs. Include other jobs/services using the same subnet and preserve headroom. Do not confuse DPU capacity with IP address count.
4. **Inventory network interfaces:** Filter ENIs by subnet and inspect status, description, requester-managed attributes, attachment, tags, and creation time. Correlate candidates with Glue job runs. Do not delete resources solely because they look old.
5. **Prove cleanup behaviour:** In CloudTrail, filter EC2 management events for `DeleteNetworkInterface`; inspect the event principal, event time, ENI ID, error code and message. Compare successful/denied deletion times with Glue run end times. A denied event points to an authorization/control-policy issue; a later successful deletion points to cleanup latency; no matching event requires further investigation rather than an assumption.
6. **Separate job control-plane permissions:** Inspect CloudFormation stack events and CloudTrail Glue `CreateJob`, `UpdateJob`, and `DeleteJob` events. Determine whether the deployment identity's resource ARN scope matches the actual physical job name.
7. **Evaluate all effective policy layers:** Inspect the Glue execution role's policies, permissions boundary, session policy, SCP and any applicable endpoint policy. Separately inspect the CloudFormation service/deployment role and `iam:PassRole`.
8. **Mitigate based on evidence:** Reduce concurrency/worker demand if necessary, enable job queuing for transient bursts, expand or select a suitably sized subnet if capacity is structurally inadequate, and repair the exact denied permission if cleanup is blocked. These mitigations address different causes and may need to be combined.

### 10. Additional operational mitigations from AWS guidance

- **Job queuing:** Enable Glue job queuing where supported and appropriate, with a finite queue timeout. It smooths temporary contention but is not a substitute for sufficient address capacity.
- **Worker sizing:** Validate worker type and worker count against actual workload needs. Avoid oversizing jobs by default.
- **Subnet capacity:** Ensure the selected subnet has adequate free addresses for peak concurrent runs plus other consumers and operational headroom. Consider a larger subnet or a dedicated Glue subnet when network design permits.
- **Cleanup latency:** Measure the environment's actual release delay from CloudTrail instead of assuming immediate reuse or inserting an arbitrary fixed sleep.
- **Deployment lifecycle:** Do not equate CloudFormation stack deletion with termination of every Glue run or completion of every network cleanup operation. Drain/verify runs and cleanup before aggressive redeployment.
- **Monitoring:** Alert on low available IPv4 addresses, growth in unused Glue-associated ENIs, failed job starts, queue wait time, concurrent runs, and unusually long cleanup delay.

### References for this incident

- [AWS re:Post — Resolve the subnet free-address error in AWS Glue](https://repost.aws/knowledge-center/glue-specified-subnet-free-addresses) — causes, worker/address capacity, ENI cleanup timing, CloudTrail method, and job queuing.
- [AWS re:Post — AWS Glue does not clean up network interfaces](https://repost.aws/questions/QUrmpoQEFxRwWvt5Es6nGmaA/aws-glue-does-not-clean-up-network-interfaces) — community incident discussion; useful as a secondary signal, not definitive service documentation.
