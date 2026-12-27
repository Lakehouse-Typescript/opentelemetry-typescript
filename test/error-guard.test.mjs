import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DeliveryError, isDeliveryError } from 'opentelemetry-typescript/errors';
import { isDeliveryError as fromRoot } from 'opentelemetry-typescript';

test('isDeliveryError matches the public class and retryable', () => {
  assert.equal(fromRoot, isDeliveryError);
  const error = new DeliveryError('Temporary failure', true);
  assert.ok(isDeliveryError(error));
  assert.ok(isDeliveryError(error, true));
  assert.ok(isDeliveryError(error, false, true));
  assert.equal(isDeliveryError(error, false), false);
  assert.equal(isDeliveryError({ retryable: true }), false);
  assert.equal(isDeliveryError(null), false);
});
