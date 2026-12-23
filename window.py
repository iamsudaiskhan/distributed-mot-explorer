"""The desktop window. It runs only on process 0 and talks to the others through `Cluster`."""
import tkinter as tk
from tkinter import messagebox, ttk

from matplotlib.backends.backend_tkagg import FigureCanvasTkAgg
from matplotlib.figure import Figure

import shard

FIELDS = [("Make", "make"), ("Model (458* works)", "model"), ("First used in", "year"),
          ("Min miles", "min_miles"), ("Max miles", "max_miles"), ("Rows to show", "limit")]


def draw(rates, title, by):
    figure = Figure(figsize=(8.5, 5), layout="tight")
    axes = figure.add_subplot()
    axes.plot([bucket * (10 if by == "mileage" else 1) for bucket, _, _ in rates], [r for _, r, _ in rates], marker="o")
    axes.set(title=title, ylim=(0, 105), ylabel="Pass rate (%)",
             xlabel="Vehicle age at test (years)" if by == "age" else "Mileage at test (thousands)")
    axes.grid(alpha=0.3)
    return figure


class Window:
    def __init__(self, root, cluster):
        self.root, self.cluster = root, cluster
        root.title(f"MOT explorer ({cluster.comm.Get_size()} processes)")
        root.geometry("1200x700")
        form = ttk.Frame(root, padding=8)
        form.pack(fill="x")
        self.fields = {}
        for column, (label, key) in enumerate(FIELDS):
            ttk.Label(form, text=label).grid(row=0, column=column, sticky="w", padx=3)
            self.fields[key] = ttk.Entry(form, width=14)
            self.fields[key].grid(row=1, column=column, sticky="ew", padx=3)
            form.columnconfigure(column, weight=1)
        self.fields["limit"].insert(0, "1000")
        for column, (text, action) in enumerate([
                ("Search", self.search), ("Pass rate by age", lambda: self.chart("age")),
                ("Pass rate by mileage", lambda: self.chart("mileage"))]):
            ttk.Button(form, text=text, command=action).grid(row=2, column=column, sticky="ew", padx=3, pady=6)
        self.status = tk.StringVar(value="Type a make and model, then press Search.")
        ttk.Label(root, textvariable=self.status).pack(fill="x", padx=10)

        frame = ttk.Frame(root, padding=8)
        frame.pack(fill="both", expand=True)
        self.table = ttk.Treeview(frame, columns=shard.COLUMNS, show="headings")
        for name in shard.COLUMNS:
            self.table.heading(name, text=name)
            self.table.column(name, width=88, anchor="w")
        bar = ttk.Scrollbar(frame, command=self.table.yview)
        self.table.configure(yscrollcommand=bar.set)
        bar.pack(side="right", fill="y")
        self.table.pack(fill="both", expand=True)
        root.bind("<Return>", lambda event: self.search())

    def read(self):
        values = {key: entry.get().strip() for key, entry in self.fields.items()}
        for label, key in FIELDS[2:]:
            try:
                values[key] = int(values[key]) if values[key] else None
            except ValueError:
                raise ValueError(f"{label} must be a whole number") from None
        return values

    def run(self, action):
        self.status.set("Searching every process...")
        self.root.update_idletasks()
        try:
            action(self.read())
        except (ValueError, RuntimeError) as problem:
            self.status.set("")
            messagebox.showerror("MOT explorer", str(problem))

    def search(self):
        def action(values):
            limit = max(values.pop("limit") or 1000, 0)
            count, rows = self.cluster.search(limit, **values)
            self.table.delete(*self.table.get_children())
            for row in rows:
                self.table.insert("", "end", values=["" if v is None else v for v in row])
            self.status.set(f"{count:,} matching tests, first {len(rows):,} shown ({self.cluster.timing})")
        self.run(action)

    def chart(self, by):
        def action(values):
            if not (values["make"] and values["model"]):
                raise ValueError("Type a make and a model first")
            rates = self.cluster.pass_rates(by, make=values["make"], model=values["model"])
            self.status.set(f"{sum(n for _, _, n in rates):,} tests ({self.cluster.timing})")
            if not rates:
                raise ValueError("No tests found for that make and model")
            title = f"Pass rate of {values['make'].upper()} {values['model'].upper()} by {by}"
            popup = tk.Toplevel(self.root)
            popup.title("Pass rate")
            FigureCanvasTkAgg(draw(rates, title, by), popup).get_tk_widget().pack(fill="both", expand=True)
        self.run(action)


def show(cluster):
    root = tk.Tk()
    Window(root, cluster)
    root.mainloop()
