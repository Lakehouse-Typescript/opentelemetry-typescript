import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DeliveryError } from 'opentelemetry-typescript';
import { DeliveryError as CatalogError } from 'opentelemetry-typescript/errors';

test('the error entry point preserves DeliveryError identity', () => {
  assert.equal(CatalogError, DeliveryError);
});
