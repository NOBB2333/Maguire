using System.Diagnostics;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Scheduling;

/// <summary>
/// Scheduling class separating latency-sensitive interactive tasks from heavy asset transfers (<c>08-CONCURRENCY-OPTIONS.md</c> §4.3).
/// </summary>
public enum DrrTaskClass
{
    /// <summary>
    /// Low-latency real-time query task with bounded reserved service share.
    /// </summary>
    Realtime = 0,

    /// <summary>
    /// Lightweight interactive JSON API task.
    /// </summary>
    InteractiveJson = 1,

    /// <summary>
    /// Standard HTML page parse/collection task.
    /// </summary>
    StandardHtml = 2,

    /// <summary>
    /// Heavy binary/file streaming task with higher estimated resource cost.
    /// </summary>
    LargeAsset = 3,
}

/// <summary>
/// Priority bucket within a DRR leaf queue.
/// </summary>
public enum SchedulingPriorityBucket
{
    /// <summary>
    /// Background batch priority.
    /// </summary>
    Low = 0,

    /// <summary>
    /// Default task priority.
    /// </summary>
    Normal = 1,

    /// <summary>
    /// Elevated priority.
    /// </summary>
    High = 2,

    /// <summary>
    /// Urgent priority.
    /// </summary>
    Urgent = 3,
}

/// <summary>
/// Options configuring <see cref="HierarchicalDrrScheduler{TItem}"/> quanta, ageing, and realtime share.
/// </summary>
public sealed class HierarchicalDrrOptions
{
    /// <summary>
    /// Gets or sets the base cost quantum added per DRR round (defaults to 100).
    /// </summary>
    public int BaseQuantum { get; init; } = 100;

    /// <summary>
    /// Gets or sets the maximum accumulated deficit multiplier (prevents idle burst accumulation; defaults to 4).
    /// </summary>
    public int MaxDeficitMultiplier { get; init; } = 4;

    /// <summary>
    /// Gets or sets the elapsed time after which a waiting lower-priority item ages upward by one priority bucket.
    /// </summary>
    public TimeSpan AgeingInterval { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets or sets the maximum consecutive <see cref="DrrTaskClass.Realtime"/> dequeues before guaranteeing a batch turn
    /// so realtime traffic cannot starve batch runs (defaults to 4).
    /// </summary>
    public int RealtimeMaxConsecutiveTurns { get; init; } = 4;
}

/// <summary>
/// Scheduling descriptor submitted to <see cref="HierarchicalDrrScheduler{TItem}"/>.
/// </summary>
public readonly record struct DrrScheduleEntry<TItem>(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    RunId RunId,
    DrrTaskClass TaskClass,
    string SourceId,
    int EstimatedCost,
    SchedulingPriorityBucket Priority,
    TItem Item);

/// <summary>
/// Multi-level Deficit Round Robin scheduler across <c>Tenant -&gt; Solution -&gt; Spider -&gt; Run -&gt; TaskClass</c>
/// with cross-cutting source eligibility filtering (zero head-of-line blocking), cost-normalized quanta,
/// bounded realtime reservation, and O(1) priority-bucket ageing (<c>TECHNICAL-SPEC.md</c> §8.2, §8.4, <c>P02</c>, <c>P14</c>).
/// </summary>
public sealed class HierarchicalDrrScheduler<TItem>
{
    private readonly Lock _gate = new();
    private readonly HierarchicalDrrOptions _options;
    private readonly long _ageingIntervalTicks;
    private readonly Dictionary<TenantId, TenantNode> _tenants = new();
    private readonly List<TenantNode> _activeTenants = [];
    private readonly Dictionary<ResourceScopeKey, int> _scopeWeights = new();
    private readonly Dictionary<TenantId, Queue<RealtimeLeafItem>> _realtimeByTenant = new();
    private readonly List<TenantId> _activeRealtimeTenants = [];
    private int _tenantCursor;
    private int _realtimeTenantCursor;
    private int _consecutiveRealtimeTurns;
    private int _count;

    /// <summary>
    /// Initializes a new <see cref="HierarchicalDrrScheduler{TItem}"/>.
    /// </summary>
    public HierarchicalDrrScheduler(HierarchicalDrrOptions? options = null)
    {
        _options = options ?? new HierarchicalDrrOptions();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.BaseQuantum);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxDeficitMultiplier);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.RealtimeMaxConsecutiveTurns);
        if (_options.AgeingInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "AgeingInterval must be positive.");
        }

        _ageingIntervalTicks = (long)(_options.AgeingInterval.TotalSeconds * Stopwatch.Frequency);
    }

    /// <summary>
    /// Gets the total number of queued items across all tenants and classes.
    /// </summary>
    public int Count
    {
        get
        {
            using (_gate.EnterScope())
            {
                return _count;
            }
        }
    }

    /// <summary>
    /// Configures a relative DRR weight (<c>&gt;= 1</c>) for a hierarchical scope.
    /// </summary>
    public void SetScopeWeight(ResourceScopeKey scope, int weight)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(weight);
        using (_gate.EnterScope())
        {
            _scopeWeights[scope] = weight;
        }
    }

    /// <summary>
    /// Enqueues an item into the hierarchical DRR structure.
    /// </summary>
    public void Enqueue(in DrrScheduleEntry<TItem> entry, long? monotonicTimestamp = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(entry.SourceId);
        int cost = Math.Max(1, entry.EstimatedCost);
        long nowTicks = monotonicTimestamp ?? Stopwatch.GetTimestamp();
        LeafItem leafItem = new(entry.SourceId, cost, entry.Priority, nowTicks, entry.Item);

        using (_gate.EnterScope())
        {
            _count++;
            if (entry.TaskClass == DrrTaskClass.Realtime)
            {
                if (!_realtimeByTenant.TryGetValue(entry.TenantId, out Queue<RealtimeLeafItem>? rtQueue))
                {
                    rtQueue = new Queue<RealtimeLeafItem>();
                    _realtimeByTenant[entry.TenantId] = rtQueue;
                }

                if (rtQueue.Count == 0)
                {
                    _activeRealtimeTenants.Add(entry.TenantId);
                }

                rtQueue.Enqueue(new RealtimeLeafItem(
                    entry.TenantId,
                    entry.SolutionId,
                    entry.SpiderId,
                    entry.RunId,
                    entry.SourceId,
                    cost,
                    entry.Priority,
                    nowTicks,
                    entry.Item));
                return;
            }

            if (!_tenants.TryGetValue(entry.TenantId, out TenantNode? tenant))
            {
                tenant = new TenantNode(entry.TenantId);
                _tenants[entry.TenantId] = tenant;
            }

            if (!tenant.IsActive)
            {
                tenant.IsActive = true;
                _activeTenants.Add(tenant);
            }

            tenant.Enqueue(entry.SolutionId, entry.SpiderId, entry.RunId, entry.TaskClass, leafItem);
        }
    }

    /// <summary>
    /// Attempts to dequeue the next fair, cost-eligible, and source-eligible item without blocking on saturated sources.
    /// </summary>
    public bool TryDequeue(
        Func<string, bool>? isSourceEligible,
        out DrrScheduleEntry<TItem> entry,
        long? monotonicTimestamp = null)
    {
        long nowTicks = monotonicTimestamp ?? Stopwatch.GetTimestamp();

        using (_gate.EnterScope())
        {
            if (_count == 0)
            {
                entry = default;
                return false;
            }

            // Bounded reserved share for Realtime tasks with per-tenant DRR fairness, without starving batch queues.
            if (_activeRealtimeTenants.Count > 0 &&
                (_consecutiveRealtimeTurns < _options.RealtimeMaxConsecutiveTurns || _activeTenants.Count == 0))
            {
                if (TryDequeueEligibleFromRealtime(isSourceEligible, out RealtimeLeafItem rtItem))
                {
                    _consecutiveRealtimeTurns++;
                    _count--;
                    entry = new DrrScheduleEntry<TItem>(
                        rtItem.TenantId,
                        rtItem.SolutionId,
                        rtItem.SpiderId,
                        rtItem.RunId,
                        DrrTaskClass.Realtime,
                        rtItem.SourceId,
                        rtItem.EstimatedCost,
                        rtItem.Priority,
                        rtItem.Item);
                    return true;
                }
            }

            if (_activeTenants.Count == 0)
            {
                // Fallback to realtime queue if batch queues are empty even after max consecutive turns.
                if (TryDequeueEligibleFromRealtime(isSourceEligible, out RealtimeLeafItem rtItem))
                {
                    _count--;
                    entry = new DrrScheduleEntry<TItem>(
                        rtItem.TenantId,
                        rtItem.SolutionId,
                        rtItem.SpiderId,
                        rtItem.RunId,
                        DrrTaskClass.Realtime,
                        rtItem.SourceId,
                        rtItem.EstimatedCost,
                        rtItem.Priority,
                        rtItem.Item);
                    return true;
                }

                entry = default;
                return false;
            }

            int tenantCount = _activeTenants.Count;
            // Allow enough sweeps so every tenant can accumulate up to MaxDeficitMultiplier rounds without starvation.
            int maxVisits = Math.Max(tenantCount * (_options.MaxDeficitMultiplier + 1), tenantCount + 4);

            for (int visit = 0; visit < maxVisits && _activeTenants.Count > 0; visit++)
            {
                if (_tenantCursor >= _activeTenants.Count)
                {
                    _tenantCursor = 0;
                }

                TenantNode tenant = _activeTenants[_tenantCursor];
                if (!tenant.TurnActive)
                {
                    int tenantWeight = GetWeight(new ResourceScopeKey(ResourceScopeKind.Tenant, tenant.TenantId.Value));
                    int quantum = _options.BaseQuantum * tenantWeight;
                    int maxDeficit = quantum * _options.MaxDeficitMultiplier;
                    tenant.Deficit = Math.Min(maxDeficit, tenant.Deficit + quantum);
                    tenant.TurnActive = true;
                }

                bool allowOversized = visit >= tenantCount * _options.MaxDeficitMultiplier;
                if (tenant.TryPopEligible(
                    this,
                    nowTicks,
                    _ageingIntervalTicks,
                    isSourceEligible,
                    allowOversized,
                    out SolutionId solId,
                    out SpiderId spiderId,
                    out RunId runId,
                    out DrrTaskClass taskClass,
                    out LeafItem item))
                {
                    _consecutiveRealtimeTurns = 0;
                    _count--;
                    if (tenant.TotalItems == 0)
                    {
                        RemoveActiveTenantAt(_tenantCursor);
                    }
                    else if (tenant.Deficit <= 0)
                    {
                        tenant.TurnActive = false;
                        _tenantCursor = (_tenantCursor + 1) % _activeTenants.Count;
                    }

                    entry = new DrrScheduleEntry<TItem>(
                        tenant.TenantId,
                        solId,
                        spiderId,
                        runId,
                        taskClass,
                        item.SourceId,
                        item.EstimatedCost,
                        item.Priority,
                        item.Item);
                    return true;
                }

                tenant.TurnActive = false;
                if (tenant.TotalItems == 0)
                {
                    RemoveActiveTenantAt(_tenantCursor);
                }
                else
                {
                    _tenantCursor = (_tenantCursor + 1) % _activeTenants.Count;
                }
            }

            // If all batch queues had ineligible sources, check realtime fallback once more.
            if (_activeRealtimeTenants.Count > 0 && TryDequeueEligibleFromRealtime(isSourceEligible, out RealtimeLeafItem fallbackRt))
            {
                _count--;
                entry = new DrrScheduleEntry<TItem>(
                    fallbackRt.TenantId,
                    fallbackRt.SolutionId,
                    fallbackRt.SpiderId,
                    fallbackRt.RunId,
                    DrrTaskClass.Realtime,
                    fallbackRt.SourceId,
                    fallbackRt.EstimatedCost,
                    fallbackRt.Priority,
                    fallbackRt.Item);
                return true;
            }

            entry = default;
            return false;
        }
    }

    private bool TryDequeueEligibleFromRealtime(Func<string, bool>? isSourceEligible, out RealtimeLeafItem item)
    {
        int activeCount = _activeRealtimeTenants.Count;
        for (int t = 0; t < activeCount && _activeRealtimeTenants.Count > 0; t++)
        {
            if (_realtimeTenantCursor >= _activeRealtimeTenants.Count)
            {
                _realtimeTenantCursor = 0;
            }

            TenantId tenantId = _activeRealtimeTenants[_realtimeTenantCursor];
            Queue<RealtimeLeafItem> queue = _realtimeByTenant[tenantId];
            int n = queue.Count;
            for (int i = 0; i < n; i++)
            {
                RealtimeLeafItem candidate = queue.Dequeue();
                if (isSourceEligible is null || isSourceEligible(candidate.SourceId))
                {
                    item = candidate;
                    if (queue.Count == 0)
                    {
                        RemoveActiveRealtimeTenantAt(_realtimeTenantCursor);
                    }
                    else
                    {
                        _realtimeTenantCursor = (_realtimeTenantCursor + 1) % _activeRealtimeTenants.Count;
                    }

                    return true;
                }

                queue.Enqueue(candidate);
            }

            _realtimeTenantCursor = (_realtimeTenantCursor + 1) % _activeRealtimeTenants.Count;
        }

        item = default;
        return false;
    }

    private void RemoveActiveRealtimeTenantAt(int index)
    {
        int last = _activeRealtimeTenants.Count - 1;
        if (index != last)
        {
            _activeRealtimeTenants[index] = _activeRealtimeTenants[last];
        }

        _activeRealtimeTenants.RemoveAt(last);
        if (_activeRealtimeTenants.Count == 0 || _realtimeTenantCursor >= _activeRealtimeTenants.Count)
        {
            _realtimeTenantCursor = 0;
        }
    }

    private int GetWeight(ResourceScopeKey scope) =>
        _scopeWeights.TryGetValue(scope, out int w) ? w : 1;

    private void RemoveActiveTenantAt(int index)
    {
        TenantNode node = _activeTenants[index];
        node.IsActive = false;
        node.TurnActive = false;
        int last = _activeTenants.Count - 1;
        if (index != last)
        {
            _activeTenants[index] = _activeTenants[last];
        }

        _activeTenants.RemoveAt(last);
        if (_activeTenants.Count == 0)
        {
            _tenantCursor = 0;
        }
        else if (_tenantCursor >= _activeTenants.Count)
        {
            _tenantCursor = 0;
        }
    }

    private readonly record struct RealtimeLeafItem(
        TenantId TenantId,
        SolutionId SolutionId,
        SpiderId SpiderId,
        RunId RunId,
        string SourceId,
        int EstimatedCost,
        SchedulingPriorityBucket Priority,
        long EnqueuedTicks,
        TItem Item);

    private readonly record struct LeafItem(
        string SourceId,
        int EstimatedCost,
        SchedulingPriorityBucket Priority,
        long EnqueuedTicks,
        TItem Item);

    private sealed class TenantNode(TenantId tenantId)
    {
        private readonly Dictionary<SolutionId, SolutionNode> _solutions = new();
        private readonly List<SolutionNode> _activeSolutions = [];
        private int _cursor;

        public TenantId TenantId { get; } = tenantId;
        public int Deficit { get; set; }
        public bool TurnActive { get; set; }
        public bool IsActive { get; set; }
        public int TotalItems { get; private set; }

        public void Enqueue(SolutionId solId, SpiderId spiderId, RunId runId, DrrTaskClass taskClass, in LeafItem item)
        {
            TotalItems++;
            if (!_solutions.TryGetValue(solId, out SolutionNode? sol))
            {
                sol = new SolutionNode(solId);
                _solutions[solId] = sol;
            }

            if (!sol.IsActive)
            {
                sol.IsActive = true;
                _activeSolutions.Add(sol);
            }

            sol.Enqueue(spiderId, runId, taskClass, item);
        }

        public bool TryPopEligible(
            HierarchicalDrrScheduler<TItem> owner,
            long nowTicks,
            long ageingTicks,
            Func<string, bool>? isSourceEligible,
            bool allowOversized,
            out SolutionId solId,
            out SpiderId spiderId,
            out RunId runId,
            out DrrTaskClass taskClass,
            out LeafItem item)
        {
            int count = _activeSolutions.Count;
            for (int i = 0; i < count && _activeSolutions.Count > 0; i++)
            {
                if (_cursor >= _activeSolutions.Count)
                {
                    _cursor = 0;
                }

                SolutionNode sol = _activeSolutions[_cursor];
                if (!sol.TurnActive)
                {
                    int weight = owner.GetWeight(new ResourceScopeKey(ResourceScopeKind.Solution, sol.SolutionId.Value));
                    int quantum = owner._options.BaseQuantum * weight;
                    sol.Deficit = Math.Min(quantum * owner._options.MaxDeficitMultiplier, sol.Deficit + quantum);
                    sol.TurnActive = true;
                }

                if (sol.TryPopEligible(
                    owner,
                    Deficit,
                    nowTicks,
                    ageingTicks,
                    isSourceEligible,
                    allowOversized,
                    out spiderId,
                    out runId,
                    out taskClass,
                    out item))
                {
                    Deficit -= item.EstimatedCost;
                    TotalItems--;
                    solId = sol.SolutionId;

                    if (sol.TotalItems == 0)
                    {
                        RemoveActiveAt(_cursor);
                    }
                    else if (sol.Deficit <= 0)
                    {
                        sol.TurnActive = false;
                        _cursor = (_cursor + 1) % _activeSolutions.Count;
                    }

                    return true;
                }

                sol.TurnActive = false;
                if (sol.TotalItems == 0)
                {
                    RemoveActiveAt(_cursor);
                }
                else
                {
                    _cursor = (_cursor + 1) % _activeSolutions.Count;
                }
            }

            solId = default;
            spiderId = default;
            runId = default;
            taskClass = default;
            item = default;
            return false;
        }

        private void RemoveActiveAt(int index)
        {
            SolutionNode node = _activeSolutions[index];
            node.IsActive = false;
            node.TurnActive = false;
            int last = _activeSolutions.Count - 1;
            if (index != last)
            {
                _activeSolutions[index] = _activeSolutions[last];
            }

            _activeSolutions.RemoveAt(last);
            if (_cursor >= _activeSolutions.Count)
            {
                _cursor = 0;
            }
        }
    }

    private sealed class SolutionNode(SolutionId solutionId)
    {
        private readonly Dictionary<SpiderId, SpiderNode> _spiders = new();
        private readonly List<SpiderNode> _activeSpiders = [];
        private int _cursor;

        public SolutionId SolutionId { get; } = solutionId;
        public int Deficit { get; set; }
        public bool TurnActive { get; set; }
        public bool IsActive { get; set; }
        public int TotalItems { get; private set; }

        public void Enqueue(SpiderId spiderId, RunId runId, DrrTaskClass taskClass, in LeafItem item)
        {
            TotalItems++;
            if (!_spiders.TryGetValue(spiderId, out SpiderNode? spider))
            {
                spider = new SpiderNode(spiderId);
                _spiders[spiderId] = spider;
            }

            if (!spider.IsActive)
            {
                spider.IsActive = true;
                _activeSpiders.Add(spider);
            }

            spider.Enqueue(runId, taskClass, item);
        }

        public bool TryPopEligible(
            HierarchicalDrrScheduler<TItem> owner,
            int parentDeficit,
            long nowTicks,
            long ageingTicks,
            Func<string, bool>? isSourceEligible,
            bool allowOversized,
            out SpiderId spiderId,
            out RunId runId,
            out DrrTaskClass taskClass,
            out LeafItem item)
        {
            if (parentDeficit <= 0)
            {
                spiderId = default;
                runId = default;
                taskClass = default;
                item = default;
                return false;
            }

            int count = _activeSpiders.Count;
            for (int i = 0; i < count && _activeSpiders.Count > 0; i++)
            {
                if (_cursor >= _activeSpiders.Count)
                {
                    _cursor = 0;
                }

                SpiderNode spider = _activeSpiders[_cursor];
                if (!spider.TurnActive)
                {
                    int weight = owner.GetWeight(new ResourceScopeKey(ResourceScopeKind.Spider, spider.SpiderId.Value));
                    int quantum = owner._options.BaseQuantum * weight;
                    spider.Deficit = Math.Min(quantum * owner._options.MaxDeficitMultiplier, spider.Deficit + quantum);
                    spider.TurnActive = true;
                }

                if (spider.TryPopEligible(
                    owner,
                    Math.Min(parentDeficit, Deficit),
                    nowTicks,
                    ageingTicks,
                    isSourceEligible,
                    allowOversized,
                    out runId,
                    out taskClass,
                    out item))
                {
                    Deficit -= item.EstimatedCost;
                    TotalItems--;
                    spiderId = spider.SpiderId;

                    if (spider.TotalItems == 0)
                    {
                        RemoveActiveAt(_cursor);
                    }
                    else if (spider.Deficit <= 0)
                    {
                        spider.TurnActive = false;
                        _cursor = (_cursor + 1) % _activeSpiders.Count;
                    }

                    return true;
                }

                spider.TurnActive = false;
                if (spider.TotalItems == 0)
                {
                    RemoveActiveAt(_cursor);
                }
                else
                {
                    _cursor = (_cursor + 1) % _activeSpiders.Count;
                }
            }

            spiderId = default;
            runId = default;
            taskClass = default;
            item = default;
            return false;
        }

        private void RemoveActiveAt(int index)
        {
            SpiderNode node = _activeSpiders[index];
            node.IsActive = false;
            node.TurnActive = false;
            int last = _activeSpiders.Count - 1;
            if (index != last)
            {
                _activeSpiders[index] = _activeSpiders[last];
            }

            _activeSpiders.RemoveAt(last);
            if (_cursor >= _activeSpiders.Count)
            {
                _cursor = 0;
            }
        }
    }

    private sealed class SpiderNode(SpiderId spiderId)
    {
        private readonly Dictionary<RunId, RunNode> _runs = new();
        private readonly List<RunNode> _activeRuns = [];
        private int _cursor;

        public SpiderId SpiderId { get; } = spiderId;
        public int Deficit { get; set; }
        public bool TurnActive { get; set; }
        public bool IsActive { get; set; }
        public int TotalItems { get; private set; }

        public void Enqueue(RunId runId, DrrTaskClass taskClass, in LeafItem item)
        {
            TotalItems++;
            if (!_runs.TryGetValue(runId, out RunNode? run))
            {
                run = new RunNode(runId);
                _runs[runId] = run;
            }

            if (!run.IsActive)
            {
                run.IsActive = true;
                _activeRuns.Add(run);
            }

            run.Enqueue(taskClass, item);
        }

        public bool TryPopEligible(
            HierarchicalDrrScheduler<TItem> owner,
            int parentDeficit,
            long nowTicks,
            long ageingTicks,
            Func<string, bool>? isSourceEligible,
            bool allowOversized,
            out RunId runId,
            out DrrTaskClass taskClass,
            out LeafItem item)
        {
            if (parentDeficit <= 0)
            {
                runId = default;
                taskClass = default;
                item = default;
                return false;
            }

            int count = _activeRuns.Count;
            for (int i = 0; i < count && _activeRuns.Count > 0; i++)
            {
                if (_cursor >= _activeRuns.Count)
                {
                    _cursor = 0;
                }

                RunNode run = _activeRuns[_cursor];
                if (!run.TurnActive)
                {
                    int weight = owner.GetWeight(new ResourceScopeKey(ResourceScopeKind.Run, run.RunId.ToString()));
                    int quantum = owner._options.BaseQuantum * weight;
                    run.Deficit = Math.Min(quantum * owner._options.MaxDeficitMultiplier, run.Deficit + quantum);
                    run.TurnActive = true;
                }

                if (run.TryPopEligible(
                    owner,
                    Math.Min(parentDeficit, Deficit),
                    nowTicks,
                    ageingTicks,
                    isSourceEligible,
                    allowOversized,
                    out taskClass,
                    out item))
                {
                    Deficit -= item.EstimatedCost;
                    TotalItems--;
                    runId = run.RunId;

                    if (run.TotalItems == 0)
                    {
                        RemoveActiveAt(_cursor);
                    }
                    else if (run.Deficit <= 0)
                    {
                        run.TurnActive = false;
                        _cursor = (_cursor + 1) % _activeRuns.Count;
                    }

                    return true;
                }

                run.TurnActive = false;
                if (run.TotalItems == 0)
                {
                    RemoveActiveAt(_cursor);
                }
                else
                {
                    _cursor = (_cursor + 1) % _activeRuns.Count;
                }
            }

            runId = default;
            taskClass = default;
            item = default;
            return false;
        }

        private void RemoveActiveAt(int index)
        {
            RunNode node = _activeRuns[index];
            node.IsActive = false;
            node.TurnActive = false;
            int last = _activeRuns.Count - 1;
            if (index != last)
            {
                _activeRuns[index] = _activeRuns[last];
            }

            _activeRuns.RemoveAt(last);
            if (_cursor >= _activeRuns.Count)
            {
                _cursor = 0;
            }
        }
    }

    private sealed class RunNode(RunId runId)
    {
        private readonly Dictionary<DrrTaskClass, TaskClassNode> _classes = new();
        private readonly List<TaskClassNode> _activeClasses = [];
        private int _cursor;

        public RunId RunId { get; } = runId;
        public int Deficit { get; set; }
        public bool TurnActive { get; set; }
        public bool IsActive { get; set; }
        public int TotalItems { get; private set; }

        public void Enqueue(DrrTaskClass taskClass, in LeafItem item)
        {
            TotalItems++;
            if (!_classes.TryGetValue(taskClass, out TaskClassNode? node))
            {
                node = new TaskClassNode(taskClass);
                _classes[taskClass] = node;
            }

            if (!node.IsActive)
            {
                node.IsActive = true;
                _activeClasses.Add(node);
            }

            node.Enqueue(item);
        }

        public bool TryPopEligible(
            HierarchicalDrrScheduler<TItem> owner,
            int parentDeficit,
            long nowTicks,
            long ageingTicks,
            Func<string, bool>? isSourceEligible,
            bool allowOversized,
            out DrrTaskClass taskClass,
            out LeafItem item)
        {
            if (parentDeficit <= 0)
            {
                taskClass = default;
                item = default;
                return false;
            }

            int count = _activeClasses.Count;
            for (int i = 0; i < count && _activeClasses.Count > 0; i++)
            {
                if (_cursor >= _activeClasses.Count)
                {
                    _cursor = 0;
                }

                TaskClassNode cls = _activeClasses[_cursor];
                if (!cls.TurnActive)
                {
                    int quantum = owner._options.BaseQuantum;
                    cls.Deficit = Math.Min(quantum * owner._options.MaxDeficitMultiplier, cls.Deficit + quantum);
                    cls.TurnActive = true;
                }

                int budget = allowOversized && Deficit > 0 && cls.Deficit > 0
                    ? int.MaxValue
                    : Math.Min(parentDeficit, Math.Min(Deficit, cls.Deficit));
                if (cls.TryPopEligible(budget, nowTicks, ageingTicks, isSourceEligible, out item))
                {
                    cls.Deficit -= item.EstimatedCost;
                    Deficit -= item.EstimatedCost;
                    TotalItems--;
                    taskClass = cls.TaskClass;

                    if (cls.TotalItems == 0)
                    {
                        RemoveActiveAt(_cursor);
                    }
                    else if (cls.Deficit <= 0)
                    {
                        cls.TurnActive = false;
                        _cursor = (_cursor + 1) % _activeClasses.Count;
                    }

                    return true;
                }

                cls.TurnActive = false;
                if (cls.TotalItems == 0)
                {
                    RemoveActiveAt(_cursor);
                }
                else
                {
                    _cursor = (_cursor + 1) % _activeClasses.Count;
                }
            }

            taskClass = default;
            item = default;
            return false;
        }

        private void RemoveActiveAt(int index)
        {
            TaskClassNode node = _activeClasses[index];
            node.IsActive = false;
            node.TurnActive = false;
            int last = _activeClasses.Count - 1;
            if (index != last)
            {
                _activeClasses[index] = _activeClasses[last];
            }

            _activeClasses.RemoveAt(last);
            if (_cursor >= _activeClasses.Count)
            {
                _cursor = 0;
            }
        }
    }

    private sealed class TaskClassNode(DrrTaskClass taskClass)
    {
        private readonly Dictionary<string, SourceBucket> _sources = new(StringComparer.Ordinal);
        private readonly List<SourceBucket> _activeSources = [];
        private int _cursor;

        public DrrTaskClass TaskClass { get; } = taskClass;
        public int Deficit { get; set; }
        public bool TurnActive { get; set; }
        public bool IsActive { get; set; }
        public int TotalItems { get; private set; }

        public void Enqueue(in LeafItem item)
        {
            TotalItems++;
            if (!_sources.TryGetValue(item.SourceId, out SourceBucket? bucket))
            {
                bucket = new SourceBucket(item.SourceId);
                _sources[item.SourceId] = bucket;
            }

            if (!bucket.IsActive)
            {
                bucket.IsActive = true;
                _activeSources.Add(bucket);
            }

            bucket.Enqueue(item);
        }

        public bool TryPopEligible(
            int budget,
            long nowTicks,
            long ageingTicks,
            Func<string, bool>? isSourceEligible,
            out LeafItem item)
        {
            if (budget <= 0)
            {
                item = default;
                return false;
            }

            int count = _activeSources.Count;
            for (int i = 0; i < count && _activeSources.Count > 0; i++)
            {
                if (_cursor >= _activeSources.Count)
                {
                    _cursor = 0;
                }

                SourceBucket bucket = _activeSources[_cursor];
                // Skip saturated cross-cutting sources without head-of-line blocking eligible sources.
                if (isSourceEligible is null || isSourceEligible(bucket.SourceId))
                {
                    if (bucket.TryPopWithinBudget(budget, nowTicks, ageingTicks, out item))
                    {
                        TotalItems--;
                        if (bucket.TotalItems == 0)
                        {
                            RemoveActiveAt(_cursor);
                        }
                        else
                        {
                            _cursor = (_cursor + 1) % _activeSources.Count;
                        }

                        return true;
                    }
                }

                _cursor = (_cursor + 1) % _activeSources.Count;
            }

            item = default;
            return false;
        }

        private void RemoveActiveAt(int index)
        {
            SourceBucket node = _activeSources[index];
            node.IsActive = false;
            int last = _activeSources.Count - 1;
            if (index != last)
            {
                _activeSources[index] = _activeSources[last];
            }

            _activeSources.RemoveAt(last);
            if (_cursor >= _activeSources.Count)
            {
                _cursor = 0;
            }
        }
    }

    private sealed class SourceBucket(string sourceId)
    {
        private readonly Queue<LeafItem>[] _priorityQueues =
        [
            new Queue<LeafItem>(),
            new Queue<LeafItem>(),
            new Queue<LeafItem>(),
            new Queue<LeafItem>(),
        ];

        public string SourceId { get; } = sourceId;
        public bool IsActive { get; set; }
        public int TotalItems { get; private set; }

        public void Enqueue(in LeafItem item)
        {
            int idx = Math.Clamp((int)item.Priority, 0, 3);
            _priorityQueues[idx].Enqueue(item);
            TotalItems++;
        }

        public bool TryPopWithinBudget(int budget, long nowTicks, long ageingTicks, out LeafItem item)
        {
            // O(1) scan of the 4 priority bucket heads with ageing boost to prevent starvation.
            int bestBucket = -1;
            int bestEffectivePriority = -1;

            for (int b = 3; b >= 0; b--)
            {
                if (_priorityQueues[b].Count == 0)
                {
                    continue;
                }

                LeafItem head = _priorityQueues[b].Peek();
                if (head.EstimatedCost > budget)
                {
                    continue;
                }

                int ageBoost = ageingTicks > 0
                    ? (int)Math.Min(3, Math.Max(0, (nowTicks - head.EnqueuedTicks) / ageingTicks))
                    : 0;
                int effectivePriority = Math.Min(3, b + ageBoost);

                if (effectivePriority > bestEffectivePriority)
                {
                    bestEffectivePriority = effectivePriority;
                    bestBucket = b;
                    if (bestEffectivePriority == 3 && b == 3)
                    {
                        break;
                    }
                }
            }

            if (bestBucket < 0)
            {
                item = default;
                return false;
            }

            item = _priorityQueues[bestBucket].Dequeue();
            TotalItems--;
            return true;
        }
    }
}
