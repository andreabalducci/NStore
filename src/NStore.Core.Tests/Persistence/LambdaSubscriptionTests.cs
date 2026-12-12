using System;
using System.Threading.Tasks;
using NStore.Core.Persistence;
using Xunit;

namespace NStore.Core.Tests.Persistence
{
    public class LambdaSubscriptionTests
    {
        private readonly ChunkProcessor _empty = (chunk => Task.FromResult(true));

        [Fact]
        public void new_subscription_should_be_healthy()
        {
            var subscription = new LambdaSubscription(_empty);

            Assert.False(subscription.ReadCompleted);
            Assert.False(subscription.Failed);
            Assert.Null(subscription.LastError);
            Assert.Equal(0, subscription.FailedPosition);
        }

        [Fact]
        public async Task should_track_errors()
        {
            var subscription = new LambdaSubscription(_empty);

            var ex = new Exception("message");
            await subscription.OnErrorAsync(1, ex).ConfigureAwait(false);

            Assert.True(subscription.Failed);
            Assert.Same(ex, subscription.LastError);
            Assert.Equal(1, subscription.FailedPosition);
        }

        [Fact]
        public async Task successful_empty_retry_should_clear_failed_and_keep_last_error_details()
        {
            var subscription = new LambdaSubscription(_empty);
            var error = new TimeoutException("Store unavailable");
            await subscription.OnErrorAsync(42, error);

            await subscription.OnStartAsync(42);
            await subscription.StoppedAsync(42);
            Assert.True(subscription.Failed);

            await subscription.OnStartAsync(42);
            Assert.True(subscription.Failed);
            await subscription.CompletedAsync(0);

            Assert.False(subscription.Failed);
            Assert.Same(error, subscription.LastError);
            Assert.Equal(42, subscription.FailedPosition);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task successful_terminal_callback_should_clear_failed_only_after_it_completes(bool complete)
        {
            var processing = new TaskCompletionSource<bool>();
            var callback = new TaskCompletionSource<bool>();
            long callbackPosition = 0;
            var subscription = new LambdaSubscription(chunk => processing.Task);
            var error = new TimeoutException("Store unavailable");
            await subscription.OnErrorAsync(42, error);
            await subscription.OnStartAsync(42);

            if (!complete)
            {
                var next = subscription.OnNextAsync(null);
                Assert.False(next.IsCompleted);
                Assert.True(subscription.Failed);
                processing.SetResult(false);
                Assert.False(await next);
                Assert.True(subscription.Failed);
                subscription.OnStop = position =>
                {
                    callbackPosition = position;
                    return callback.Task;
                };
            }
            else
            {
                subscription.OnComplete = position =>
                {
                    callbackPosition = position;
                    return callback.Task;
                };
            }

            var terminal = complete ? subscription.CompletedAsync(43) : subscription.StoppedAsync(43);
            Assert.Equal(43, callbackPosition);
            Assert.False(terminal.IsCompleted);
            Assert.True(subscription.Failed);
            Assert.True(subscription.ReadCompleted);

            callback.SetResult(true);
            await terminal;

            Assert.False(subscription.Failed);
            Assert.True(subscription.ReadCompleted);
            Assert.Same(error, subscription.LastError);
            Assert.Equal(42, subscription.FailedPosition);
        }

        [Fact]
        public async Task synchronous_voluntary_stop_should_clear_failed_and_keep_error_details()
        {
            var subscription = new LambdaSubscription(chunk => Task.FromResult(false));
            var error = new TimeoutException("Store unavailable");
            await subscription.OnErrorAsync(42, error);
            await subscription.OnStartAsync(42);

            Assert.False(await subscription.OnNextAsync(null));
            Assert.True(subscription.Failed);
            await subscription.StoppedAsync(43);

            Assert.False(subscription.Failed);
            Assert.True(subscription.ReadCompleted);
            Assert.Same(error, subscription.LastError);
            Assert.Equal(42, subscription.FailedPosition);
        }

        [Theory]
        [InlineData(true, false)]
        [InlineData(false, false)]
        [InlineData(true, true)]
        [InlineData(false, true)]
        public async Task unsuccessful_terminal_callback_should_preserve_failure(bool complete, bool cancel)
        {
            var subscription = new LambdaSubscription(chunk => Task.FromResult(false));
            var error = new TimeoutException("Store unavailable");
            var callbackError = new InvalidOperationException("Callback failed");
            var callback = new TaskCompletionSource<bool>();
            await subscription.OnErrorAsync(42, error);
            await subscription.OnStartAsync(42);
            Assert.False(await subscription.OnNextAsync(null));
            subscription.OnComplete = position => callback.Task;
            subscription.OnStop = position => callback.Task;

            var terminal = complete ? subscription.CompletedAsync(43) : subscription.StoppedAsync(43);
            if (cancel)
            {
                callback.SetCanceled();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => terminal);
            }
            else
            {
                callback.SetException(callbackError);
                Assert.Same(callbackError, await Assert.ThrowsAsync<InvalidOperationException>(() => terminal));
            }

            Assert.True(subscription.Failed);
            Assert.True(subscription.ReadCompleted);
            Assert.Same(error, subscription.LastError);
            Assert.Equal(42, subscription.FailedPosition);

            if (!complete)
            {
                subscription.OnStop = null;
                await subscription.StoppedAsync(43);
                Assert.True(subscription.Failed);
            }
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task synchronous_terminal_callback_exception_should_preserve_failure(bool complete)
        {
            var subscription = new LambdaSubscription(chunk => Task.FromResult(false));
            var error = new TimeoutException("Store unavailable");
            var callbackError = new InvalidOperationException("Callback failed");
            await subscription.OnErrorAsync(42, error);
            await subscription.OnStartAsync(42);
            Assert.False(await subscription.OnNextAsync(null));
            subscription.OnComplete = position => throw callbackError;
            subscription.OnStop = position => throw callbackError;

            Assert.Same(callbackError, await Assert.ThrowsAsync<InvalidOperationException>(() =>
                complete
                    ? subscription.CompletedAsync(43)
                    : subscription.StoppedAsync(43)));

            Assert.True(subscription.Failed);
            Assert.True(subscription.ReadCompleted);
            Assert.Same(error, subscription.LastError);
            Assert.Equal(42, subscription.FailedPosition);
        }

        [Fact]
        public async Task should_intercept_on_error()
        {
            Exception trackedException = null;
            long trackedPosition = 0;
            var subscription = new LambdaSubscription(_empty)
            {
                OnError = (position, exception) =>
                {
                    trackedException = exception;
                    trackedPosition = position;
                    return Task.CompletedTask;
                }
            };

            var ex = new Exception("message");
            await subscription.OnErrorAsync(1, ex).ConfigureAwait(false);

            Assert.True(subscription.Failed);
            Assert.Same(ex, trackedException);
            Assert.Equal(1, trackedPosition);
        }

        [Fact]
        public async Task should_call_on_start_delegate()
        {
            long trackedPosition = 0;
            var subscription = new LambdaSubscription(_empty)
            {
                OnStart = position =>
                {
                    trackedPosition = position;
                    return Task.CompletedTask;
                }
            };

            await subscription.OnStartAsync(1).ConfigureAwait(false);
            Assert.Equal(1, trackedPosition);
        }

        [Fact]
        public async Task should_call_on_stop_delegate()
        {
            long trackedPosition = 0;
            var subscription = new LambdaSubscription(_empty)
            {
                OnStop = position =>
                 {
                     trackedPosition = position;
                     return Task.CompletedTask;
                 }
            };

            await subscription.StoppedAsync(1).ConfigureAwait(false);
            Assert.Equal(1, trackedPosition);
            Assert.True(subscription.ReadCompleted);
        }

        [Fact]
        public async Task should_call_on_complete_delegate()
        {
            long trackedPosition = 0;
            var subscription = new LambdaSubscription(_empty)
            {
                OnComplete = position =>
                {
                    trackedPosition = position;
                    return Task.CompletedTask;
                }
            };

            await subscription.CompletedAsync(1).ConfigureAwait(false);

            Assert.Equal(1, trackedPosition);
            Assert.True(subscription.ReadCompleted);
        }
    }
}
