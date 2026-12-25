const paths = {
  rules: "M5 4h14v5H5zM5 15h14v5H5zM12 9v6",
  test: "M9 3h6M10 3v6l-5.5 9.5A1.7 1.7 0 0 0 6 21h12a1.7 1.7 0 0 0 1.5-2.5L14 9V3M7.5 15h9",
  alerts: "M6 16V11a6 6 0 0 1 12 0v5l1.5 2h-15zM10 21h4",
  settings: "M4 7h9M17 7h3M4 17h3M11 17h9M15 4.5v5M9 14.5v5",
  plus: "M12 5v14M5 12h14",
  check: "M5 12.5l4.5 4.5L19 7.5",
  cross: "M6 6l12 12M18 6L6 18",
  warning: "M12 4L2.8 20h18.4zM12 10v4.5M12 17.2v.3",
  info: "M12 3a9 9 0 1 0 0 18 9 9 0 0 0 0-18zM12 11v5.5M12 7.7v.3",
  search: "M10.5 4a6.5 6.5 0 1 0 0 13 6.5 6.5 0 0 0 0-13zM15.5 15.5L20 20",
  trash: "M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13M10 11v5M14 11v5",
  key: "M8 11a4.5 4.5 0 1 0 0 9 4.5 4.5 0 0 0 0-9zM11.3 12.3L20 3.6M16.5 7l3 3M14 9.6l2 2",
  up: "M12 19V6M6 11.5L12 5.5l6 6",
  down: "M12 5v13M6 12.5l6 6 6-6",
  more: "M5.5 12h.01M12 12h.01M18.5 12h.01",
  undo: "M8 5L4 9l4 4M4 9h10a5.5 5.5 0 0 1 0 11h-4",
  edit: "M4 20h4L19.5 8.5l-4-4L4 16zM13 7l4 4",
  history: "M4 12a8 8 0 1 0 2.6-5.9L4 8.5M4 4v4.5h4.5M12 8v4.5l3 2",
  pause: "M8.5 5v14M15.5 5v14",
  play: "M8 5l11 7-11 7z",
  send: "M4 12l16-8-6 16-3-6.5zM11 13.5L20 4",
  lock: "M6 11h12v9H6zM8.5 11V8a3.5 3.5 0 0 1 7 0v3",
  spark: "M11 4l1.8 5.2L18 11l-5.2 1.8L11 18l-1.8-5.2L4 11l5.2-1.8zM18.5 4v4M16.5 6h4M19 16.5v3M17.5 18h3",
  event: "M13 3L5 13.5h6L10 21l8-10.5h-6z",
  sequence: "M5 6h.01M5 12h.01M5 18h.01M9.5 6H20M9.5 12H20M9.5 18H20",
  window: "M12 4a8.5 8.5 0 1 0 0 17 8.5 8.5 0 0 0 0-17zM12 8v4.5l3 2M9.5 1.8h5",
  all_of: "M9 5a7 7 0 1 0 0 14A7 7 0 0 0 9 5zM15 5a7 7 0 1 0 0 14 7 7 0 0 0 0-14z",
  any_of: "M12 20v-7M12 13L5 5M12 13l7-8M5 9.5V5h4.5M19 9.5V5h-4.5",
  blank: "M6 3h8l4 4v14H6zM14 3v4h4",
  offline: "M4 4l16 16M8.5 8.6A7 7 0 0 0 5 14a4 4 0 0 0 4 4h8M12 7a6.5 6.5 0 0 1 6 5 3.4 3.4 0 0 1 2.4 4.5",
} as const;

export type IconName = keyof typeof paths;

/** Decoration only: the text next to it, or the label of its button, says the same. */
export function Icon({ name }: { name: IconName }) {
  return (
    <svg className="icon" viewBox="0 0 24 24" aria-hidden="true">
      <path d={paths[name]} />
    </svg>
  );
}
