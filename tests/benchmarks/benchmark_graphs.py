import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import numpy as np
from scipy import stats
import json

# Configuración estética para papers académicos
plt.style.use('seaborn-v0_8-paper')
sns.set_palette("husl")
plt.rcParams.update({
    'font.size': 11,
    'font.family': 'serif',
    'font.serif': ['Times New Roman'],
    'axes.labelsize': 12,
    'axes.titlesize': 13,
    'xtick.labelsize': 10,
    'ytick.labelsize': 10,
    'legend.fontsize': 10,
    'figure.titlesize': 14,
    'figure.dpi': 300,
    'savefig.dpi': 300,
    'savefig.bbox': 'tight',
    'pdf.fonttype': 42,  # Para texto editable en PDFs
    'ps.fonttype': 42
})

RESULTS_FILE = "benchmark_results_paper.csv"
RAW_DATA_FILE = "benchmark_raw_data.json"
OUTPUT_DIR = "figures/"

class PaperPlotGenerator:
    def __init__(self, csv_path, raw_path=None):
        self.df = pd.read_csv(csv_path)
        self.raw_data = None
        
        if raw_path:
            try:
                with open(raw_path, 'r') as f:
                    self.raw_data = json.load(f)
            except:
                print("⚠️ No se pudo cargar datos raw, algunas gráficas no estarán disponibles")
        
        # Calcular agregados por escenario (media ± std)
        self.agg_df = self.df.groupby('rules_count').agg({
            'throughput_events_sec': ['mean', 'std'],
            'latency_mean_ms': ['mean', 'std'],
            'latency_p95_ms': ['mean', 'std'],
            'latency_p99_ms': ['mean', 'std'],
            'cpu_mean_percent': ['mean', 'std'],
            'cpu_max_percent': ['mean', 'std'],
            'mem_mean_mb': ['mean', 'std'],
            'mem_max_mb': ['mean', 'std'],
            'processing_rate': ['mean', 'std'],
            'match_ratio': ['mean', 'std']
        }).reset_index()
        
        # Aplanar multi-index
        self.agg_df.columns = ['_'.join(col).strip('_') for col in self.agg_df.columns.values]
        
        print(f"✅ Datos cargados: {len(self.df)} mediciones, {len(self.agg_df)} configuraciones únicas")

    def plot_throughput_vs_rules(self):
        """Fig 1: Throughput vs Número de Reglas con barras de error"""
        fig, ax = plt.subplots(figsize=(8, 5))
        
        x = self.agg_df['rules_count']
        y = self.agg_df['throughput_events_sec_mean']
        yerr = self.agg_df['throughput_events_sec_std']
        
        ax.errorbar(x, y, yerr=yerr, marker='o', linewidth=2, markersize=8,
                    capsize=5, capthick=2, label='Throughput')
        
        ax.set_xlabel('Number of Rules', fontweight='bold')
        ax.set_ylabel('Throughput (events/sec)', fontweight='bold')
        ax.set_title('System Throughput vs Rule Scalability')
        ax.grid(True, alpha=0.3, linestyle='--')
        ax.set_xscale('log')
        
        # Línea de tendencia
        z = np.polyfit(np.log(x), y, 1)
        p = np.poly1d(z)
        ax.plot(x, p(np.log(x)), "--", alpha=0.5, color='red', label='Trend')
        
        ax.legend()
        plt.tight_layout()
        plt.savefig(f'{OUTPUT_DIR}fig1_throughput_vs_rules.pdf')
        plt.savefig(f'{OUTPUT_DIR}fig1_throughput_vs_rules.png')
        print("✓ Fig 1: Throughput vs Rules guardada")
        plt.close()

    def plot_latency_percentiles(self):
        """Fig 2: Latencias P50, P95, P99 vs Reglas"""
        fig, ax = plt.subplots(figsize=(8, 5))
        
        x = self.agg_df['rules_count']
        
        # P95 y P99
        ax.errorbar(x, self.agg_df['latency_p95_ms_mean'], 
                    yerr=self.agg_df['latency_p95_ms_std'],
                    marker='s', linewidth=2, markersize=7, capsize=4,
                    label='P95 Latency')
        
        ax.errorbar(x, self.agg_df['latency_p99_ms_mean'],
                    yerr=self.agg_df['latency_p99_ms_std'],
                    marker='^', linewidth=2, markersize=7, capsize=4,
                    label='P99 Latency')
        
        ax.set_xlabel('Number of Rules', fontweight='bold')
        ax.set_ylabel('Latency (ms)', fontweight='bold')
        ax.set_title('Latency Percentiles vs Rule Count')
        ax.set_xscale('log')
        ax.set_yscale('log')
        ax.grid(True, alpha=0.3, linestyle='--', which='both')
        ax.legend()
        
        plt.tight_layout()
        plt.savefig(f'{OUTPUT_DIR}fig2_latency_percentiles.pdf')
        plt.savefig(f'{OUTPUT_DIR}fig2_latency_percentiles.png')
        print("✓ Fig 2: Latency Percentiles guardada")
        plt.close()

    def plot_resource_consumption(self):
        """Fig 3: CPU y RAM vs Reglas (eje dual)"""
        fig, ax1 = plt.subplots(figsize=(8, 5))
        
        x = self.agg_df['rules_count']
        
        # CPU (eje izquierdo)
        color1 = 'tab:blue'
        ax1.set_xlabel('Number of Rules', fontweight='bold')
        ax1.set_ylabel('CPU Usage (%)', color=color1, fontweight='bold')
        line1 = ax1.errorbar(x, self.agg_df['cpu_mean_percent_mean'],
                            yerr=self.agg_df['cpu_mean_percent_std'],
                            color=color1, marker='o', linewidth=2, markersize=7,
                            capsize=4, label='CPU Mean')
        ax1.tick_params(axis='y', labelcolor=color1)
        ax1.grid(True, alpha=0.3, linestyle='--')
        
        # RAM (eje derecho)
        ax2 = ax1.twinx()
        color2 = 'tab:orange'
        ax2.set_ylabel('Memory Usage (MB)', color=color2, fontweight='bold')
        line2 = ax2.errorbar(x, self.agg_df['mem_mean_mb_mean'],
                            yerr=self.agg_df['mem_mean_mb_std'],
                            color=color2, marker='s', linewidth=2, markersize=7,
                            capsize=4, label='Memory Mean')
        ax2.tick_params(axis='y', labelcolor=color2)
        
        # Combinar leyendas
        lines = [line1, line2]
        labels = ['CPU Mean (%)', 'Memory Mean (MB)']
        ax1.legend(lines, labels, loc='upper left')
        
        ax1.set_xscale('log')
        plt.title('Resource Consumption vs Rule Scalability')
        plt.tight_layout()
        plt.savefig(f'{OUTPUT_DIR}fig3_resources_dual_axis.pdf')
        plt.savefig(f'{OUTPUT_DIR}fig3_resources_dual_axis.png')
        print("✓ Fig 3: Resource Consumption guardada")
        plt.close()

    def plot_latency_cdf(self):
        """Fig 4: CDF de latencias por configuración (muestra representativa)"""
        if not self.raw_data:
            print("⚠️ Fig 4 requiere datos raw, omitida")
            return
        
        fig, ax = plt.subplots(figsize=(8, 5))
        
        # Seleccionar configuraciones representativas
        configs_to_plot = [10, 100, 500, 1000]
        
        for config in configs_to_plot:
            latencies = []
            for entry in self.raw_data:
                if entry['rules_count'] == config:
                    latencies.extend(entry.get('latencies_raw', []))
            
            if latencies:
                sorted_lat = np.sort(latencies)
                cdf = np.arange(1, len(sorted_lat) + 1) / len(sorted_lat)
                ax.plot(sorted_lat, cdf, linewidth=2, label=f'{config} rules')
        
        ax.set_xlabel('Latency (ms)', fontweight='bold')
        ax.set_ylabel('CDF', fontweight='bold')
        ax.set_title('Cumulative Distribution Function of Latencies')
        ax.set_xscale('log')
        ax.grid(True, alpha=0.3, linestyle='--')
        ax.legend()
        
        plt.tight_layout()
        plt.savefig(f'{OUTPUT_DIR}fig4_latency_cdf.pdf')
        plt.savefig(f'{OUTPUT_DIR}fig4_latency_cdf.png')
        print("✓ Fig 4: Latency CDF guardada")
        plt.close()

    def plot_latency_boxplot(self):
        """Fig 5: Boxplot de latencias por configuración"""
        fig, ax = plt.subplots(figsize=(10, 6))
        
        # Preparar datos para boxplot
        data_to_plot = []
        labels = []
        
        for rules in sorted(self.df['rules_count'].unique()):
            subset = self.df[self.df['rules_count'] == rules]['latency_mean_ms']
            data_to_plot.append(subset)
            labels.append(str(int(rules)))
        
        bp = ax.boxplot(data_to_plot, tick_labels=labels, patch_artist=True,
                        showmeans=True, meanline=True,
                        boxprops=dict(facecolor='lightblue', alpha=0.7),
                        medianprops=dict(color='red', linewidth=2),
                        meanprops=dict(color='green', linewidth=2, linestyle='--'))
        
        ax.set_xlabel('Number of Rules', fontweight='bold')
        ax.set_ylabel('Mean Latency (ms)', fontweight='bold')
        ax.set_title('Latency Distribution Across Configurations')
        ax.grid(True, alpha=0.3, axis='y', linestyle='--')
        
        # Leyenda personalizada
        from matplotlib.lines import Line2D
        legend_elements = [
            Line2D([0], [0], color='red', linewidth=2, label='Median'),
            Line2D([0], [0], color='green', linewidth=2, linestyle='--', label='Mean')
        ]
        ax.legend(handles=legend_elements)
        
        plt.tight_layout()
        plt.savefig(f'{OUTPUT_DIR}fig5_latency_boxplot.pdf')
        plt.savefig(f'{OUTPUT_DIR}fig5_latency_boxplot.png')
        print("✓ Fig 5: Latency Boxplot guardada")
        plt.close()

    def plot_processing_efficiency(self):
        """Fig 6: Processing Rate vs Throughput (eficiencia del sistema)"""
        fig, ax = plt.subplots(figsize=(8, 5))
        
        x = self.agg_df['rules_count']
        y1 = self.agg_df['throughput_events_sec_mean']
        y2 = self.agg_df['processing_rate_mean']
        
        ax.plot(x, y1, marker='o', linewidth=2, markersize=7, label='Input Throughput')
        ax.plot(x, y2, marker='s', linewidth=2, markersize=7, label='Processing Rate')
        
        ax.set_xlabel('Number of Rules', fontweight='bold')
        ax.set_ylabel('Rate (events/sec)', fontweight='bold')
        ax.set_title('Input vs Processing Rate (System Efficiency)')
        ax.set_xscale('log')
        ax.grid(True, alpha=0.3, linestyle='--')
        ax.legend()
        
        plt.tight_layout()
        plt.savefig(f'{OUTPUT_DIR}fig6_processing_efficiency.pdf')
        plt.savefig(f'{OUTPUT_DIR}fig6_processing_efficiency.png')
        print("✓ Fig 6: Processing Efficiency guardada")
        plt.close()

    def plot_scalability_heatmap(self):
        """Fig 7: Heatmap de métricas clave"""
        fig, axes = plt.subplots(2, 2, figsize=(12, 10))
        
        metrics = [
            ('throughput_events_sec_mean', 'Throughput\n(events/sec)'),
            ('latency_p99_ms_mean', 'P99 Latency\n(ms)'),
            ('cpu_mean_percent_mean', 'CPU Usage\n(%)'),
            ('mem_mean_mb_mean', 'Memory Usage\n(MB)')
        ]
        
        for ax, (metric, title) in zip(axes.flatten(), metrics):
            data = self.agg_df.pivot_table(
                values=metric,
                index='rules_count',
                aggfunc='mean'
            )
            
            im = ax.imshow([data.values], aspect='auto', cmap='YlOrRd')
            ax.set_yticks([0])
            ax.set_yticklabels(['Value'])
            ax.set_xticks(range(len(data)))
            ax.set_xticklabels([int(x) for x in data.index], rotation=45)
            ax.set_xlabel('Number of Rules', fontweight='bold')
            ax.set_title(title, fontweight='bold')
            
            # Anotaciones (fix para numpy arrays)
            values_array = data.values.flatten()
            mean_val = values_array.mean()
            for i, val in enumerate(values_array):
                ax.text(i, 0, f'{float(val):.1f}', ha='center', va='center',
                       color='white' if val > mean_val else 'black',
                       fontweight='bold')
            
            plt.colorbar(im, ax=ax)
        
        plt.tight_layout()
        plt.savefig(f'{OUTPUT_DIR}fig7_metrics_heatmap.pdf')
        plt.savefig(f'{OUTPUT_DIR}fig7_metrics_heatmap.png')
        print("✓ Fig 7: Metrics Heatmap guardada")
        plt.close()

    def generate_summary_table(self):
        """Tabla LaTeX para el paper"""
        summary = self.agg_df[[
            'rules_count', 
            'throughput_events_sec_mean', 'throughput_events_sec_std',
            'latency_p95_ms_mean', 'latency_p95_ms_std',
            'latency_p99_ms_mean', 'latency_p99_ms_std',
            'cpu_mean_percent_mean', 'cpu_mean_percent_std',
            'mem_mean_mb_mean', 'mem_mean_mb_std'
        ]].copy()
        
        # Formatear para LaTeX (usando 'std' en lugar de σ para evitar problemas de encoding)
        summary.columns = [
            'Rules', 
            'Throughput (ev/s)', 'Throughput Std',
            'P95 Lat. (ms)', 'P95 Std',
            'P99 Lat. (ms)', 'P99 Std',
            'CPU (\%)', 'CPU Std',
            'Memory (MB)', 'Memory Std'
        ]
        
        # Redondear
        for col in summary.columns[1:]:
            summary[col] = summary[col].round(2)
        
        latex_table = summary.to_latex(index=False, float_format="%.2f")
        
        with open(f'{OUTPUT_DIR}summary_table.tex', 'w', encoding='utf-8') as f:
            f.write(latex_table)
        
        print("✓ Tabla LaTeX guardada en summary_table.tex")
        
        # También CSV para fácil importación
        summary.to_csv(f'{OUTPUT_DIR}summary_table.csv', index=False)
        print("✓ Tabla CSV guardada en summary_table.csv")

    def generate_all_plots(self):
        """Genera todas las figuras de una vez"""
        import os
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        
        print("="*70)
        print("📊 GENERANDO FIGURAS PARA PAPER Q1")
        print("="*70)
        
        self.plot_throughput_vs_rules()
        self.plot_latency_percentiles()
        self.plot_resource_consumption()
        self.plot_latency_cdf()
        self.plot_latency_boxplot()
        self.plot_processing_efficiency()
        self.plot_scalability_heatmap()
        self.generate_summary_table()
        
        print("="*70)
        print(f"✅ TODAS LAS FIGURAS GENERADAS EN '{OUTPUT_DIR}'")
        print("="*70)
        print("\n📁 Archivos generados:")
        print("   - fig1_throughput_vs_rules.pdf/png")
        print("   - fig2_latency_percentiles.pdf/png")
        print("   - fig3_resources_dual_axis.pdf/png")
        print("   - fig4_latency_cdf.pdf/png")
        print("   - fig5_latency_boxplot.pdf/png")
        print("   - fig6_processing_efficiency.pdf/png")
        print("   - fig7_metrics_heatmap.pdf/png")
        print("   - summary_table.tex (para LaTeX)")
        print("   - summary_table.csv (para análisis)")

    def statistical_analysis(self):
        """Análisis estadístico adicional para la discusión del paper"""
        print("\n" + "="*70)
        print("📈 ANÁLISIS ESTADÍSTICO")
        print("="*70)
        
        # Correlaciones
        print("\n1. CORRELACIONES (Pearson):")
        correlations = self.df[[
            'rules_count', 'throughput_events_sec', 'latency_p99_ms',
            'cpu_mean_percent', 'mem_mean_mb'
        ]].corr()
        
        print(correlations.to_string())
        
        # Regresión lineal: Latencia vs Reglas
        print("\n2. REGRESIÓN LINEAL (Log Rules vs Latency P99):")
        x = np.log(self.agg_df['rules_count'])
        y = self.agg_df['latency_p99_ms_mean']
        slope, intercept, r_value, p_value, std_err = stats.linregress(x, y)
        
        print(f"   Ecuación: Latency = {intercept:.2f} + {slope:.2f} * log(Rules)")
        print(f"   R² = {r_value**2:.4f}")
        print(f"   p-value = {p_value:.6f}")
        
        # Test de normalidad de latencias
        print("\n3. TEST DE NORMALIDAD (Shapiro-Wilk para cada configuración):")
        for rules in sorted(self.df['rules_count'].unique())[:3]:  # Primeras 3
            subset = self.df[self.df['rules_count'] == rules]['latency_mean_ms']
            stat, p = stats.shapiro(subset)
            print(f"   {int(rules)} rules: W={stat:.4f}, p={p:.4f} {'(Normal)' if p > 0.05 else '(No Normal)'}")
        
        # Variabilidad entre repeticiones
        print("\n4. COEFICIENTE DE VARIACIÓN (CV) por configuración:")
        cv_data = self.df.groupby('rules_count').agg({
            'latency_mean_ms': lambda x: (x.std() / x.mean()) * 100
        }).rename(columns={'latency_mean_ms': 'CV_latency_%'})
        print(cv_data.to_string())
        
        print("="*70)


if __name__ == "__main__":
    # Generar todas las gráficas
    plotter = PaperPlotGenerator(RESULTS_FILE, RAW_DATA_FILE)
    plotter.generate_all_plots()
    plotter.statistical_analysis()
    
    print("\n💡 TIP: Usa los PDFs para el paper y los PNGs para presentaciones")
    print("💡 La tabla LaTeX se puede copiar directamente a tu documento")