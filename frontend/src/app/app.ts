/**
 * Dashboard for the Job Broker: queue, nodes and cost on one page.
 *
 * Data flow: every 2 seconds (and right after any action) the page asks
 * the API for the summary, queue, running jobs, nodes and cost report,
 * all in parallel, and stores the answers in signals. The template only
 * reads signals, so there is no manual change detection.
 *
 * Time is simulated: nothing changes on the server until the clock is
 * advanced, either with the buttons or with "Play", which advances
 * 10 simulated minutes every 2 seconds.
 */
import { Component, DestroyRef, computed, inject, signal } from '@angular/core';
import { DatePipe, DecimalPipe, PercentPipe } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { forkJoin } from 'rxjs';

import {
  API_BASE, BrokerApi, CostReport, Job, NodeInfo, Priority, SubmitRequest, Summary,
} from './api';

/** Fixed colours per team, so a team keeps its colour everywhere on the page. */
const TEAM_COLOURS = ['#2563eb', '#d97706', '#059669', '#db2777', '#7c3aed', '#0891b2', '#65a30d'];
const MAX_NODES = 10;
const REFRESH_MS = 2000;

@Component({
  selector: 'app-root',
  imports: [FormsModule, DatePipe, DecimalPipe, PercentPipe],
  templateUrl: './app.html',
  styleUrl: './app.css',
})
export class App {
  private readonly api = inject(BrokerApi);

  // Server state, refreshed every REFRESH_MS.
  readonly summary = signal<Summary | null>(null);
  readonly queue = signal<Job[]>([]);
  readonly running = signal<Job[]>([]);
  readonly nodes = signal<NodeInfo[]>([]);
  readonly cost = signal<CostReport | null>(null);

  // UI state.
  readonly error = signal<string | null>(null);
  readonly busy = signal(false);
  readonly submitting = signal(false);
  readonly playing = signal(false);
  readonly apiBase = API_BASE;
  readonly maxNodes = MAX_NODES;

  /** Submit form model (plain object bound with ngModel). */
  form: SubmitRequest = {
    team: 'vision', gpus: 1, estimated_minutes: 30, priority: 'normal', actual_minutes: 30,
  };
  readonly gpuChoices = [1, 2, 4, 8];
  readonly priorities: Priority[] = ['low', 'normal', 'high'];

  /** Largest team cost, to scale the cost bars. */
  readonly maxTeamCost = computed(() =>
    Math.max(1e-9, ...(this.cost()?.teams.map((t) => t.total_cost) ?? [0])));

  /** Node slots not in use, drawn as empty placeholders. */
  readonly emptySlots = computed(() =>
    Array.from({ length: Math.max(0, MAX_NODES - this.nodes().length) }));

  /**
   * Idempotency key for the job being submitted. It is kept until the
   * server confirms the job, so retrying after an error re-sends the same
   * key and cannot create a second job; only a confirmed submit starts a
   * new key. Same parameters on purpose (a new click after success) is a
   * new job, as it should be: teams may run identical jobs.
   */
  private submitKey = crypto.randomUUID();
  private colourOf = new Map<string, string>();
  private playTimer: ReturnType<typeof setInterval> | null = null;

  constructor() {
    this.refresh();
    const timer = setInterval(() => this.refresh(), REFRESH_MS);
    inject(DestroyRef).onDestroy(() => {
      clearInterval(timer);
      this.stop();
    });
  }

  /** Load everything in parallel; keep the old data on error. */
  refresh(): void {
    forkJoin({
      summary: this.api.summary(),
      queue: this.api.queue(),
      running: this.api.running(),
      nodes: this.api.nodes(),
      cost: this.api.cost(),
    }).subscribe({
      next: (d) => {
        this.summary.set(d.summary);
        this.queue.set(d.queue);
        this.running.set(d.running);
        this.nodes.set(d.nodes);
        this.cost.set(d.cost);
        this.error.set(null);
      },
      error: () => this.error.set(`Cannot reach the API at ${API_BASE}. Is uvicorn running?`),
    });
  }

  advance(minutes: number): void {
    this.busy.set(true);
    this.api.advance(minutes).subscribe({
      next: () => { this.busy.set(false); this.refresh(); },
      error: (e) => { this.busy.set(false); this.showError(e); this.stop(); },
    });
  }

  togglePlay(): void {
    if (this.playing()) {
      this.stop();
    } else {
      this.playing.set(true);
      this.advance(10);
      this.playTimer = setInterval(() => this.advance(10), REFRESH_MS);
    }
  }

  stop(): void {
    this.playing.set(false);
    if (this.playTimer) clearInterval(this.playTimer);
    this.playTimer = null;
  }

  submit(): void {
    if (this.submitting()) return;   // ignore double clicks while in flight
    const body: SubmitRequest = { ...this.form, team: this.form.team.trim() };
    if (!body.actual_minutes) body.actual_minutes = null;
    this.submitting.set(true);
    this.api.submit(body, this.submitKey).subscribe({
      next: () => {
        this.submitKey = crypto.randomUUID();   // confirmed: next submit is a new job
        this.submitting.set(false);
        this.refresh();
      },
      error: (e) => {
        this.submitting.set(false);             // keep the key: a retry is the same job
        this.showError(e);
      },
    });
  }

  cancel(job: Job): void {
    this.api.cancel(job.id).subscribe({ next: () => this.refresh(), error: (e) => this.showError(e) });
  }

  colour(team: string): string {
    if (!this.colourOf.has(team)) {
      this.colourOf.set(team, TEAM_COLOURS[this.colourOf.size % TEAM_COLOURS.length]);
    }
    return this.colourOf.get(team)!;
  }

  /** One entry per GPU of a node, true if in use, for the GPU strip. */
  gpuCells(n: NodeInfo): boolean[] {
    return Array.from({ length: n.total_gpus }, (_, i) => i < n.used_gpus);
  }

  private showError(e: { error?: { detail?: unknown }; message?: string }): void {
    const d = e.error?.detail;
    this.error.set(typeof d === 'string' ? d : d ? JSON.stringify(d) : (e.message ?? 'Request failed'));
  }
}
