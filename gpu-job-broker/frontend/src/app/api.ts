/**
 * Typed client for the Job Broker HTTP API (backend/broker/api.py).
 *
 * The API base URL defaults to http://127.0.0.1:8000, where
 * `uvicorn broker.api:app` listens. It can be changed without a rebuild
 * by setting `window.BROKER_API` before the app loads (see index.html).
 */
import { HttpClient } from '@angular/common/http';
import { Injectable, inject } from '@angular/core';
import { Observable } from 'rxjs';

export const API_BASE: string =
  (globalThis as { BROKER_API?: string }).BROKER_API ?? 'http://127.0.0.1:8000';

export type JobStatus = 'queued' | 'running' | 'succeeded' | 'failed' | 'cancelled';
export type Priority = 'low' | 'normal' | 'high';

export interface Job {
  id: string;
  team: string;
  gpus: number;
  estimated_minutes: number;
  priority: Priority;
  status: JobStatus;
  node_id: string | null;
  submitted_at: string;
  started_at: string | null;
  ended_at: string | null;
  wait_minutes: number;
}

export interface NodeInfo {
  id: string;
  type: string;
  team: string;
  status: 'booting' | 'ready' | 'terminated' | 'failed';
  total_gpus: number;
  used_gpus: number;
  free_gpus: number;
  job_ids: string[];
  price_per_hour: number;
  launched_at: string;
  idle_minutes: number | null;
  cost_so_far: number;
}

export interface TeamCost {
  team: string;
  jobs: number;
  gpu_hours: number;
  busy_cost: number;
  idle_cost: number;
  total_cost: number;
  nodes: number;
}

export interface CostReport {
  from: string | null;
  to: string;
  teams: TeamCost[];
  total: TeamCost & { idle_share: number };
}

export interface Summary {
  now: string;
  jobs: Record<JobStatus, number>;
  nodes_alive: number;
  gpus_total: number;
  gpus_used: number;
  cost_total: number;
  cost_idle: number;
  idle_share: number;
  policy: string;
}

export interface SubmitRequest {
  team: string;
  gpus: number;
  estimated_minutes: number;
  priority: Priority;
  actual_minutes?: number | null;
}

@Injectable({ providedIn: 'root' })
export class BrokerApi {
  private readonly http = inject(HttpClient);

  summary(): Observable<Summary> {
    return this.http.get<Summary>(`${API_BASE}/summary`);
  }
  queue(): Observable<Job[]> {
    return this.http.get<Job[]>(`${API_BASE}/queue`);
  }
  running(): Observable<Job[]> {
    return this.http.get<Job[]>(`${API_BASE}/jobs`, { params: { status: 'running' } });
  }
  nodes(): Observable<NodeInfo[]> {
    return this.http.get<NodeInfo[]>(`${API_BASE}/nodes`);
  }
  cost(): Observable<CostReport> {
    return this.http.get<CostReport>(`${API_BASE}/cost`);
  }

  /**
   * Submit a job. `key` is the Idempotency-Key: sending the same key again
   * (for example a retry after a timeout) returns the first job instead of
   * creating a second one.
   */
  submit(body: SubmitRequest, key: string): Observable<Job> {
    return this.http.post<Job>(`${API_BASE}/jobs`, body, { headers: { 'Idempotency-Key': key } });
  }
  cancel(id: string): Observable<Job> {
    return this.http.post<Job>(`${API_BASE}/jobs/${id}/cancel`, {});
  }
  advance(minutes: number): Observable<{ now: string }> {
    return this.http.post<{ now: string }>(`${API_BASE}/clock/advance`, { minutes });
  }
}
