import { BridgeError, ErrorCodes } from "../protocol";
import { projectViewEntry, type ViewEntryDTO } from "./projections";
import type { EphemeralView } from "./dispatcher";

/**
 * A core VirtualViewNavigator (structurally typed to avoid deep generics).
 * Moves are asynchronous since MindooDB 0.3.4 (a view may live in SQLite).
 */
export interface CoreNavigator {
  getCurrentEntry(): Promise<unknown>;
  gotoFirst(): Promise<boolean>;
  gotoLast(): Promise<boolean>;
  gotoNext(): Promise<boolean>;
  gotoPrev(): Promise<boolean>;
  gotoParent(): Promise<boolean>;
  gotoFirstChild(): Promise<boolean>;
  expandAll(): unknown;
  collapseAll(): unknown;
  expandToLevel(level: number): unknown;
  gotoNextSibling(): Promise<boolean>;
  gotoPrevSibling(): Promise<boolean>;
  gotoLastChild(): Promise<boolean>;
  gotoPos(posStr: string): Promise<boolean>;
  expandPos(posStr: string): unknown;
  collapsePos(posStr: string): unknown;
  select(origin: string, docId: string, selectParentCategories?: boolean): unknown;
  deselect(origin: string, docId: string): unknown;
  selectAllEntries(): unknown;
  deselectAllEntries(): unknown;
  isSelected(origin: string, docId: string): boolean;
  expand(origin: string, docId: string): unknown;
  collapse(origin: string, docId: string): unknown;
  isExpanded(entry: unknown): boolean;
  readEntries(options: { count: number; backwards?: boolean; selectedOnly?: boolean; includeCurrent?: boolean }): Promise<unknown[]>;
}

interface NavigatorEntry {
  navigator: CoreNavigator;
  /** The databases feeding the view (one, or several for a multi-database view). */
  dbIds: string[];
  /** The ephemeral view behind the navigator; refreshed on demand and disposed with it. */
  view?: EphemeralView;
  /** Live-update unsubscribe (db change listener) if a subscription is active. */
  unsubscribe?: () => void;
}

/** Owns the open VirtualViewNavigator sessions for one user session. */
export class NavigatorRegistry {
  private nextId = 1;
  private readonly navigators = new Map<string, NavigatorEntry>();

  register(navigator: CoreNavigator, dbIds: string[], view?: EphemeralView): string {
    const id = `nav-${this.nextId++}`;
    this.navigators.set(id, { navigator, dbIds, view });
    return id;
  }

  /** Apply document changes since the last update to the view. */
  async refresh(id: string): Promise<void> {
    await this.require(id).view?.update();
  }

  private require(id: string): NavigatorEntry {
    const entry = this.navigators.get(id);
    if (!entry) throw new BridgeError(ErrorCodes.NotFound, `Unknown navigator: ${id}`);
    return entry;
  }

  get(id: string): NavigatorEntry {
    return this.require(id);
  }

  setUnsubscribe(id: string, unsubscribe: () => void): void {
    const entry = this.require(id);
    entry.unsubscribe?.();
    entry.unsubscribe = unsubscribe;
  }

  clearUnsubscribe(id: string): void {
    const entry = this.navigators.get(id);
    entry?.unsubscribe?.();
    if (entry) entry.unsubscribe = undefined;
  }

  dispose(id: string): void {
    const entry = this.navigators.get(id);
    if (!entry) return;
    entry.unsubscribe?.();
    entry.view?.dispose?.();
    this.navigators.delete(id);
  }

  disposeAll(): void {
    for (const id of [...this.navigators.keys()]) this.dispose(id);
  }

  private async projectCurrent(nav: CoreNavigator): Promise<ViewEntryDTO | null> {
    const current = await nav.getCurrentEntry();
    if (!current) return null;
    return projectViewEntry(current as never, nav.isExpanded(current));
  }

  /** Dispatch a curated navigator operation and return a JSON-safe result. */
  async call(id: string, method: string, args: unknown[]): Promise<unknown> {
    const nav = this.require(id).navigator;
    switch (method) {
      case "getCurrentEntry":
        return this.projectCurrent(nav);
      case "gotoFirst":
        return (await nav.gotoFirst()) ? this.projectCurrent(nav) : null;
      case "gotoLast":
        return (await nav.gotoLast()) ? this.projectCurrent(nav) : null;
      case "gotoNext":
        return (await nav.gotoNext()) ? this.projectCurrent(nav) : null;
      case "gotoPrev":
        return (await nav.gotoPrev()) ? this.projectCurrent(nav) : null;
      case "gotoParent":
        return (await nav.gotoParent()) ? this.projectCurrent(nav) : null;
      case "gotoFirstChild":
        return (await nav.gotoFirstChild()) ? this.projectCurrent(nav) : null;
      case "expandAll":
        nav.expandAll();
        return { ok: true };
      case "collapseAll":
        nav.collapseAll();
        return { ok: true };
      case "expandToLevel":
        nav.expandToLevel(Number(args[0]));
        return { ok: true };
      case "expand":
        nav.expand(String(args[0]), String(args[1]));
        return { ok: true };
      case "collapse":
        nav.collapse(String(args[0]), String(args[1]));
        return { ok: true };
      case "gotoNextSibling":
        return (await nav.gotoNextSibling()) ? this.projectCurrent(nav) : null;
      case "gotoPrevSibling":
        return (await nav.gotoPrevSibling()) ? this.projectCurrent(nav) : null;
      case "gotoLastChild":
        return (await nav.gotoLastChild()) ? this.projectCurrent(nav) : null;
      case "gotoPos":
        return (await nav.gotoPos(String(args[0]))) ? this.projectCurrent(nav) : null;
      case "expandPos":
        nav.expandPos(String(args[0]));
        return { ok: true };
      case "collapsePos":
        nav.collapsePos(String(args[0]));
        return { ok: true };
      case "select":
        nav.select(String(args[0]), String(args[1]), Boolean(args[2]));
        return { ok: true };
      case "deselect":
        nav.deselect(String(args[0]), String(args[1]));
        return { ok: true };
      case "selectAll":
        nav.selectAllEntries();
        return { ok: true };
      case "deselectAll":
        nav.deselectAllEntries();
        return { ok: true };
      case "isSelected":
        return nav.isSelected(String(args[0]), String(args[1]));
      case "refresh":
        await this.refresh(id);
        return { ok: true };
      case "readSelected":
        return this.read(nav, false, Number(args[0] ?? 100), Number(args[1] ?? 0), true);
      case "readForward":
        return this.read(nav, false, Number(args[0] ?? 100), Number(args[1] ?? 0));
      case "readBackward":
        return this.read(nav, true, Number(args[0] ?? 100), Number(args[1] ?? 0));
      default:
        throw new BridgeError(ErrorCodes.BadRequest, `Unsupported navigator method: ${method}`);
    }
  }

  /** `limit` entries from the first (or last) one on, after skipping `offset`: one readEntries call. */
  private async read(
    nav: CoreNavigator,
    backwards: boolean,
    limit: number,
    offset: number,
    selectedOnly = false,
  ): Promise<ViewEntryDTO[]> {
    const count = Math.max(0, limit) + Math.max(0, offset);
    if (count === 0 || !(await (backwards ? nav.gotoLast() : nav.gotoFirst()))) return [];
    const entries = await nav.readEntries({ count, backwards, selectedOnly, includeCurrent: true });
    return entries.slice(Math.max(0, offset)).map((entry) => projectViewEntry(entry as never, nav.isExpanded(entry)));
  }
}
