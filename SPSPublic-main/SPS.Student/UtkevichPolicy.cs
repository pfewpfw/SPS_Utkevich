using SPS.Abstractions;
using System;
using System.Collections.Generic;
using System.Linq;

namespace SPS.Student;

public sealed class UtkevichPolicy : ISystemPolicy
{
    public IRequestPolicy RpcPolicy { get; } = new CustomRequestPolicy();

    private TimeSpan _lastNonEmptyQueueTime = TimeSpan.FromSeconds(-100);
    private int _currentQueuedJobs = 0;

    public TimeSpan? GetProcessingBudget(RequestInfo request, Random random)
    {
        return request.Kind switch
        {
            RequestKind.Metadata => TimeSpan.FromSeconds(1.2),
            RequestKind.Preview => TimeSpan.FromSeconds(2.8),
            RequestKind.Generate => TimeSpan.FromSeconds(32),
            _ => null
        };
    }

    public EndpointSelectionDecision? SelectEndpoint(RoutingContext context, Random random)
    {
        // ГЛАВНАЯ ФИШКА: Отклоняем Generate, если в очереди уже 3+ задачи.
        // Это спасает систему от перегрузки базы данных!
        if (context.Request.Kind == RequestKind.Generate && _currentQueuedJobs >= 3)
        {
            return EndpointSelectionDecision.Reject();
        }

        var availableApis = context.Endpoints
            .Where(e => e.State == InstanceState.Ready && e.Mode == EndpointMode.AllowTraffic)
            .OrderBy(e => e.OutstandingCalls)
            .ToList();

        if (availableApis.Count == 0) return null;

        if (availableApis[0].OutstandingCalls > 8) return null;

        return EndpointSelectionDecision.Assign(availableApis[0].Id);
    }

    public EndpointDecision ReviewEndpoint(EndpointContext context, Random random)
    {
        var endpoint = context.Endpoint;
        var now = context.Now;

        if (endpoint.LastHeartbeat.HasValue && now - endpoint.LastHeartbeat.Value > TimeSpan.FromSeconds(2))
        {
            if (endpoint.ProbeOutstanding) return EndpointDecision.Block();
            return EndpointDecision.Probe();
        }

        return EndpointDecision.Allow();
    }

    public CacheReadDecision OnCacheRead(CacheReadContext context, Random random)
    {
        var now = context.Now;
        var req = context.Request;

        if (context.Entry != null)
        {
            var age = now - context.Entry.SourceObservedAt;
            if (age <= req.MaxDataAge)
            {
                return CacheReadDecision.ServeCached();
            }
        }

        var pendingFetch = context.PendingFetches.FirstOrDefault(f => f.Key == req.ResourceKey);
        if (pendingFetch != null)
        {
            return CacheReadDecision.JoinFetch(pendingFetch.Id);
        }

        return CacheReadDecision.StartFetch();
    }

    public CacheWriteDecision OnCacheFill(CacheFillContext context, Random random)
    {
        // Увеличили TTL до 15 секунд для лучшего кэширования
        var ttl = TimeSpan.FromSeconds(15);

        var newItemSize = context.Value.SizeBytes;
        var capacity = context.CapacityBytes;

        if (newItemSize > capacity) return CacheWriteDecision.Skip();

        long currentSize = context.Entries.Sum(e => e.SizeBytes);
        if (currentSize + newItemSize <= capacity)
        {
            return CacheWriteDecision.Retain(ttl);
        }

        var evictionList = new List<string>();
        long spaceToFree = (currentSize + newItemSize) - capacity;
        var sortedEntries = context.Entries.OrderBy(e => e.SourceObservedAt).ToList();
        long freedSpace = 0;

        foreach (var entry in sortedEntries)
        {
            evictionList.Add(entry.Key);
            freedSpace += entry.SizeBytes;
            if (freedSpace >= spaceToFree) break;
        }

        return CacheWriteDecision.Retain(ttl, evictionList.ToArray());
    }

    public JobAssignmentDecision? SelectJobAssignment(JobSchedulingContext context, Random random)
    {
        if (context.QueuedJobs.Count == 0 || context.AvailableWorkers.Count == 0)
            return null;

        var bestJob = context.QueuedJobs
            .OrderByDescending(j => j.Request.Revenue)
            .First();

        var bestWorker = context.AvailableWorkers
            .OrderByDescending(w => w.Speed)
            .First();

        return JobAssignmentDecision.Assign(bestJob.Id, bestWorker.Id);
    }

    public JobRecoveryDecision ReviewJob(JobRecoveryContext context, Random random)
    {
        var now = context.Now;
        var job = context.Job;

        if (!job.AssignedAt.HasValue) return JobRecoveryDecision.KeepWaiting();

        var timeSinceAssignment = now - job.AssignedAt.Value;
        var timeSinceHeartbeat = job.LastHeartbeat.HasValue
            ? now - job.LastHeartbeat.Value
            : timeSinceAssignment;

        if (timeSinceHeartbeat > TimeSpan.FromSeconds(6) || timeSinceAssignment > TimeSpan.FromSeconds(22))
        {
            return JobRecoveryDecision.RequeueAfter(TimeSpan.FromSeconds(1));
        }

        return JobRecoveryDecision.KeepWaiting();
    }

    public CapacityPlan ReviewCapacity(CapacityContext context, Random random)
    {
        _currentQueuedJobs = context.QueuedJobs.Count;

        if (context.QueuedJobs.Count > 0)
        {
            _lastNonEmptyQueueTime = context.Now;
        }

        int desiredApis = 2;
        if (context.PendingCalls > 6) desiredApis = 3;

        int desiredWorkers = 2;

        if (context.QueuedJobs.Count > 0 || context.Now - _lastNonEmptyQueueTime < TimeSpan.FromSeconds(5))
        {
            desiredWorkers = 3;
        }

        if (context.QueuedJobs.Count > 2)
        {
            desiredWorkers = 4;
        }

        desiredWorkers = Math.Min(desiredWorkers, 4);

        while (desiredApis * context.Settings.Api.ComputeUnits +
               desiredWorkers * context.Settings.Worker.ComputeUnits > context.Settings.ComputeUnitLimit)
        {
            if (desiredWorkers > 2) desiredWorkers--;
            else if (desiredApis > 2) desiredApis--;
            else break;
        }

        return new CapacityPlan(desiredApis, desiredWorkers);
    }

    public void Observe(SystemObservation observation) { }

    private sealed class CustomRequestPolicy : IRequestPolicy
    {
        public TimeSpan GetTimeout(RequestContext context, Random random)
        {
            return TimeSpan.FromSeconds(4);
        }

        public RetryDecision OnResult(RequestObservation observation, Random random)
        {
            if (observation.Outcome == RequestOutcome.Unavailable || observation.Outcome == RequestOutcome.Timeout)
            {
                if (observation.Attempt < 2)
                {
                    return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(500));
                }
            }
            return RetryDecision.NoRetry();
        }
    }
}