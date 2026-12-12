using System;
using System.Threading.Tasks;

namespace NStore.Core.Persistence
{
    public class LambdaSubscription : ISubscription
    {
        public delegate Task OnErrorDelegate(long position, Exception ex);
        public delegate Task OnStartDelegate(long position);
        public delegate Task OnCompleteDelegate(long position);
        public delegate Task OnStopDelegate(long position);

        private readonly ChunkProcessor _fn;
        private bool _stoppedVoluntarily;

        public bool ReadCompleted { get; private set; }
        /// <summary>True after an error until a subsequent read completes or voluntarily stops successfully.</summary>
        public bool Failed { get; private set; }
        /// <summary>Position reported with the most recent error, including after recovery.</summary>
        public long FailedPosition { get; private set; }
        /// <summary>The most recent error, retained after recovery for diagnostics.</summary>
        public Exception LastError { get; private set; }

        public OnErrorDelegate OnError { get; set; }
        public OnStartDelegate OnStart { get; set; }
        public OnCompleteDelegate OnComplete { get; set; }
        public OnStopDelegate OnStop { get; set; }

        public LambdaSubscription(ChunkProcessor fn)
        {
            _fn = fn;
        }

        public async Task<bool> OnNextAsync(IChunk chunk)
        {
            _stoppedVoluntarily = false;
            var keepReading = await _fn(chunk).ConfigureAwait(false);
            _stoppedVoluntarily = Failed && !keepReading;
            return keepReading;
        }

        public Task OnStartAsync(long indexOrPosition)
        {
            _stoppedVoluntarily = false;
            return OnStart != null
                ? OnStart(indexOrPosition)
                : Task.CompletedTask;
        }

        public async Task CompletedAsync(long indexOrPosition)
        {
            ReadCompleted = true;
            _stoppedVoluntarily = false;
            if (OnComplete != null)
                await OnComplete(indexOrPosition).ConfigureAwait(false);
            Failed = false;
        }

        public async Task StoppedAsync(long indexOrPosition)
        {
            ReadCompleted = true;
            var clearFailure = _stoppedVoluntarily;
            _stoppedVoluntarily = false;
            if (OnStop != null)
                await OnStop(indexOrPosition).ConfigureAwait(false);
            if (clearFailure)
                Failed = false;
        }

        public Task OnErrorAsync(long indexOrPosition, Exception ex)
        {
            _stoppedVoluntarily = false;
            LastError = ex;
            FailedPosition = indexOrPosition;
            Failed = ex != null;

            return OnError != null
                ? OnError(indexOrPosition, ex)
                : Task.CompletedTask;
        }
    }
}