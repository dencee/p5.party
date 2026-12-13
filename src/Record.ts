import onChange from "on-change";

import { DeepstreamClient } from "@deepstream/client";
import { CONNECTION_STATE } from "@deepstream/client/dist/src/constants";
import { Record as DSRecord } from "@deepstream/client/dist/src/record/record";

import * as log from "./log";

import { SubscriptionCallback } from "./validate";
import { UserData, JSONValue, JSONObject, RecordData } from "./validate";
import { isJSONValue, isJSONObject, isEmpty } from "./validate";

import { patchInPlace } from "./patch";

type SharedObject = JSONObject;

const sharedRecordLookup = new WeakMap<SharedObject, Record>();
const MAX_UPDATE_INTERVAL_MS = 2147483647;

function snapshotJsonValue(value: JSONValue): JSONValue {
  const snapshot = JSON.stringify(value);
  if (snapshot === undefined) {
    throw new Error("Could not snapshot a shared property value.");
  }
  return JSON.parse(snapshot) as JSONValue;
}

export class Record {
  static #sharedUpdateIntervalMs = 50;

  static setUpdateInterval(
    intervalMs: number,
    caller = "setUpdateInterval()"
  ): void {
    if (
      !Number.isInteger(intervalMs) ||
      intervalMs < 0 ||
      intervalMs > MAX_UPDATE_INTERVAL_MS
    ) {
      log.error(
        `${caller} expects an integer interval from 0 to ${MAX_UPDATE_INTERVAL_MS} milliseconds.`,
        intervalMs
      );
      return;
    }

    Record.#sharedUpdateIntervalMs = intervalMs;
  }

  readonly #ds: DeepstreamClient;
  readonly #name: string;
  #dsRecord: DSRecord | null;
  #shared: SharedObject;
  #watchedShared: SharedObject;
  #whenLoaded: Promise<void> | null;
  #pendingChanges = new Map<string, JSONValue | undefined>();
  #pendingReplacement: JSONObject | null = null;
  #flushTimeout: ReturnType<typeof setTimeout> | null = null;

  constructor(ds: DeepstreamClient, name: string) {
    this.#ds = ds;
    this.#name = name;
    this.#dsRecord = null;
    this.#shared = {};
    this.#watchedShared = onChange(
      this.#shared,
      this.#onClientChangeData.bind(this),
      {
        onValidate: this.#onClientValidateData.bind(this),
      }
    );
    this.#whenLoaded = null;

    sharedRecordLookup.set(this.#shared, this);
  }

  async load(initObject?: UserData, overwrite = false): Promise<void> {
    if (this.#whenLoaded) {
      log.warn("Record.load() called twice!", this.#name);
      return this.#whenLoaded;
    }

    if (this.#ds.getConnectionState() !== CONNECTION_STATE.OPEN) {
      // "OPEN"
      log.error("Record.load() called before room is connected.", this.#name);
      return;
    }

    const innerLoad = async () => {
      this.#dsRecord = this.#ds.record.getRecord(this.#name);
      this.#dsRecord.subscribe(this.#onServerChangeData.bind(this), true);
      await this.#dsRecord.whenReady();
      if (!initObject) return;
      await this.initData(initObject, overwrite);
    };

    this.#whenLoaded = innerLoad();
    return this.#whenLoaded;
  }

  get whenLoaded(): Promise<void> {
    if (this.#whenLoaded === null) {
      log.error("Record.whenLoaded called before load().", this.#name);
      return Promise.reject(
        new Error("Record.whenLoaded called before load().")
      );
    }
    return this.#whenLoaded;
  }

  /**
   * sets initial data on the record only if the record is empty
   *
   * @param data initial data to set on the record
   */

  async initData(data: UserData, overwrite = false): Promise<void> {
    if (!this.#dsRecord?.isReady) {
      log.error("Record.initData() called before record ready.", this.#name);
      return;
    }

    // if (!data) return;
    if (!overwrite && !isEmpty(this.#dsRecord.get())) return; // don't overwrite existing data
    if (!isJSONObject(data, "init-data")) return; // don't try to write bad data

    // todo: allow but warn non-owner writes
    await this.#dsRecord.setWithAck(data);
  }

  setData(data: UserData): void {
    if (!this.#dsRecord?.isReady) {
      // prettier-ignore
      log.error(
        `Record.setData() called before record ready. ${
          this.#name
        }\n Ignored: ${JSON.stringify(data)}`
      );
      return;
    }
    if (!isJSONObject(data, "set-data")) return; // don't try to write bad data

    const snapshot = JSON.stringify(data);
    if (snapshot === undefined) {
      log.error(`Could not snapshot shared data for '${this.#name}'.`);
      return;
    }
    const dataSnapshot = JSON.parse(snapshot) as JSONObject;
    patchInPlace(this.#shared, dataSnapshot, "shared");

    // todo: allow but warn non-owner writes
    if (Record.#sharedUpdateIntervalMs === 0) {
      this.#flushPendingChanges();
      this.#dsRecord.set(dataSnapshot);
      return;
    }

    this.#pendingReplacement = dataSnapshot;
    this.#pendingChanges.clear();
    this.#scheduleFlush();
  }

  watchShared(callback: SubscriptionCallback, triggerNow?: boolean): void;

  watchShared(
    path: string,
    callback: SubscriptionCallback,
    triggerNow?: boolean
  ): void;

  watchShared(
    path: string | SubscriptionCallback,
    cb?: SubscriptionCallback | boolean,
    triggerNow?: boolean
  ): void {
    if (!this.#dsRecord?.isReady) {
      log.warn(`watchShared() called on '${this.#name}' before ready.`);
      return;
    }

    // @ts-expect-error subscribe overload signatures DO match watchShared
    this.#dsRecord.subscribe(path, cb, triggerNow);
  }

  get shared(): JSONObject {
    return this.#watchedShared;
  }

  get name(): string {
    return this.#name;
  }

  async delete() {
    if (!this.#dsRecord?.isReady) {
      log.error(`delete() called on ${this.#name} before ready.`);
      return;
    }

    this.#clearPendingChanges();

    return new Promise((resolve) => {
      this.#dsRecord?.once("delete", resolve);
      void this.#dsRecord?.delete();
    });
  }

  async _set(path: string, value: JSONValue) {
    // value `as RecordData` because all JSONValues ARE supported
    await this.#dsRecord?.setWithAck(path, value as RecordData);
  }

  _get(key?: string): JSONValue {
    return this.#dsRecord?.get(key) as JSONValue;
  }

  #onClientValidateData(
    path: string,
    newValue: UserData,
    oldValue: UserData
  ): boolean {
    return isJSONValue(newValue, `${this.#name}/${path}`);
  }

  #onClientChangeData(
    path: string,
    newValue: UserData,
    oldValue: UserData
  ): void {
    if (!this.#dsRecord?.isReady) {
      // prettier-ignore
      log.warn(
        `Shared object written to before ready. ${
          this.#name
        }\n Ignored: ${path} = ${JSON.stringify(newValue)}`
      );
      return;
    }
    //! experimental
    // function get(obj: JSONValue, path: string) {
    //   return path.split(".").reduce((current, key) => {
    //     return current && current[key];
    //   }, obj);
    // }

    // function propertyIsEnumerable(obj: JSONValue, path: string) {
    //   const keys = path.split(".");
    //   const lastKey = keys.pop();
    //   const parent = keys.reduce((current, key) => {
    //     return current && current[key];
    //   }, obj);
    //   // return parent && parent.hasOwnProperty(lastKey);

    //   return (
    //     parent && Object.prototype.propertyIsEnumerable.call(parent, lastKey)
    //   );
    // }

    // if (!propertyIsEnumerable(this.#shared, path)) {
    //   return; // don't sync non-enumerable properties
    // }
    //! /experimental

    // todo: warn and allow non-owner writes

    // `as JSONValue` because newValue validated in onClientValidateData
    if (Record.#sharedUpdateIntervalMs === 0) {
      this.#flushPendingChanges();
      this.#sendPathUpdate(path, newValue as JSONValue);
      return;
    }

    const snapshot =
      newValue === undefined
        ? undefined
        : snapshotJsonValue(newValue as JSONValue);
    this.#pendingChanges.delete(path);
    this.#pendingChanges.set(path, snapshot);
    this.#scheduleFlush();
  }

  #scheduleFlush(): void {
    if (this.#flushTimeout !== null) return;

    this.#flushTimeout = setTimeout(
      () => this.#flushPendingChanges(),
      Record.#sharedUpdateIntervalMs
    );
  }

  #flushPendingChanges(): void {
    if (this.#flushTimeout !== null) {
      clearTimeout(this.#flushTimeout);
      this.#flushTimeout = null;
    }

    const replacement = this.#pendingReplacement;
    const changes = [...this.#pendingChanges.entries()];
    this.#pendingReplacement = null;
    this.#pendingChanges.clear();

    if (replacement === null && changes.length === 0) return;

    if (
      !this.#dsRecord?.isReady ||
      this.#ds.getConnectionState() !== CONNECTION_STATE.OPEN
    ) {
      log.error(`Could not sync queued shared updates for '${this.#name}'.`);
      return;
    }

    if (replacement !== null) {
      this.#dsRecord.set(replacement);
    }

    for (const [path, value] of changes) {
      this.#sendPathUpdate(path, value as JSONValue);
    }
  }

  #sendPathUpdate(path: string, value: JSONValue): void {
    void this._set(path, value).catch((error: unknown) => {
      log.error(`Could not sync '${this.#name}/${path}'.`, error);
    });
  }

  #clearPendingChanges(): void {
    if (this.#flushTimeout !== null) {
      clearTimeout(this.#flushTimeout);
      this.#flushTimeout = null;
    }
    this.#pendingReplacement = null;
    this.#pendingChanges.clear();
  }

  #onServerChangeData(data: JSONObject): void {
    /* istanbul ignore next */ // the server should never be sending this
    if (!isJSONObject(data, "server-data")) {
      log.error(`Incoming server data not valid.`);
    }
    // don't replace #shared itself as #watchedShared has a reference to it
    // instead patch it to match the incoming data
    patchInPlace(this.#shared, data, "shared");
  }

  static recordForShared(watchedShared: JSONObject): Record | undefined {
    const shared = onChange.target(watchedShared);

    if (!sharedRecordLookup.has(shared)) {
      log.error(`No record found for shared object.`);
      return undefined;
    }
    return sharedRecordLookup.get(shared);
  }
}
