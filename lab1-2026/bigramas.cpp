#include <iostream>
#include <fstream>
#include <unordered_map>
#include <string>
#include <thread>
#include <vector>
#include <atomic>
#include <chrono>
#include <iomanip>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <memory>
#include <cstdint>
#include <algorithm>

using namespace std;

int NUM_WORKERS = 8;

struct Tarea {
    int numero_bloque;
    string datos;
};

// Almacena las tareas para que cada worker pueda ir sacando una
class ColaTareas {
private:
    queue<Tarea> cola;
    mutex mtx;
    condition_variable cv_no_vacia;
    condition_variable cv_no_llena;
    size_t capacidad;
    bool cerrada = false;

public:
    explicit ColaTareas(size_t capacidad_maxima) : capacidad(capacidad_maxima) {}

    void push(Tarea&& tarea) {
        unique_lock<mutex> lock(mtx);
        cv_no_llena.wait(lock, [&] {
            return cola.size() < capacidad || cerrada;
        });

        if (cerrada)
            return;

        cola.push(move(tarea));
        cv_no_vacia.notify_one();
    }

    bool pop(Tarea& tarea) {
        unique_lock<mutex> lock(mtx);
        cv_no_vacia.wait(lock, [&] { return !cola.empty() || cerrada;});

        if (cola.empty())
            return false;

        tarea = move(cola.front());
        cola.pop();
        cv_no_llena.notify_one();
        return true;
    }

    void cerrar() {
        {
            lock_guard<mutex> lock(mtx);
            cerrada = true;
        }

        cv_no_vacia.notify_all();
        cv_no_llena.notify_all();
    }
};

// uint64 se divide en 2 para almacenar el id de ambas palabras
using MapaBigramas = unordered_map<uint64_t, uint64_t>;

// Guarda las palabras, sus ids y variables para el seguimiento de progreso
struct EstadoWorker {
    unordered_map<string, uint32_t> ids_palabras;
    vector<string> palabras;
    MapaBigramas bigramas;
    atomic<int> bloque{0};
    atomic<long long> procesado{0};
    atomic<long long> total{0};
    atomic<bool> activo{false};

    EstadoWorker() {
        ids_palabras.max_load_factor(0.80f);
        bigramas.max_load_factor(0.80f);
    }
};

struct ResultadoTop {
    uint64_t clave;
    uint64_t conteo;
};

struct ComparadorTop {
    bool operator()(const ResultadoTop& a, const ResultadoTop& b) const {
        return a.conteo > b.conteo;
    }
};

inline bool esLetraASCII(unsigned char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
}

inline char aMinusculaASCII(unsigned char c) {
    if (c >= 'A' && c <= 'Z')
        return static_cast<char>(c + 32);

    return static_cast<char>(c);
}

inline bool esEspacioASCII(unsigned char c) {
    return c == ' ';
}

inline bool esSeparador(unsigned char c) {
    return !esLetraASCII(c) && !esEspacioASCII(c);
}

inline uint64_t crearClave(uint32_t id1, uint32_t id2) {
    return (static_cast<uint64_t>(id1) << 32) | static_cast<uint64_t>(id2);
}

inline uint32_t idPrimero(uint64_t clave) {
    return static_cast<uint32_t>(clave >> 32);
}

inline uint32_t idSegundo(uint64_t clave) {
    return static_cast<uint32_t>(clave & 0xFFFFFFFFULL);
}

// Si ecnuetra la palabra, devuelve su id; si no, le crea un id
uint32_t obtenerIdPalabra(string& palabra, EstadoWorker& estado) {
    auto it = estado.ids_palabras.find(palabra);

    if (it != estado.ids_palabras.end())
        return it->second;

    uint32_t id = static_cast<uint32_t>(estado.palabras.size());

    estado.palabras.push_back(palabra);
    estado.ids_palabras.emplace(estado.palabras.back(), id);

    return id;
}

//recorre las palabras, si hay una previa, forma una clave que luego incrementa su cont
void procesarBloque(const string& datos, EstadoWorker& estado) {
    string palabra_actual;
    palabra_actual.reserve(30);

    bool hay_previa = false;
    uint32_t id_previa = 0;
    size_t total = datos.size();

    constexpr size_t PASO = 8ULL * 1024ULL * 1024ULL;
    size_t ultimo_reporte = 0;

    for (size_t i = 0; i < total; ++i) {
        unsigned char c = static_cast<unsigned char>(datos[i]);

        if (esLetraASCII(c)) {
            palabra_actual.push_back(aMinusculaASCII(c));
        } 
        else {
            if (!palabra_actual.empty()) {
                uint32_t id_actual = obtenerIdPalabra(palabra_actual, estado);

                if (hay_previa) {
                    uint64_t clave = crearClave(id_previa, id_actual);
                    ++estado.bigramas[clave];
                }

                id_previa = id_actual;
                hay_previa = true;
                palabra_actual.clear();
            }

            if (!esEspacioASCII(c))
                hay_previa = false;
        }

        // Progreso
        if (i + 1 - ultimo_reporte >= PASO) {
            estado.procesado.store(static_cast<long long>(i + 1), memory_order_relaxed);
            ultimo_reporte = i + 1;
        }
    }

    if (!palabra_actual.empty()) {
        uint32_t id_actual = obtenerIdPalabra(palabra_actual, estado);

        if (hay_previa) {
            uint64_t clave = crearClave(id_previa, id_actual);
            ++estado.bigramas[clave];
        }
    }

    estado.procesado.store(static_cast<long long>(total), memory_order_relaxed);
}

void worker(ColaTareas& cola, EstadoWorker& estado) {
    Tarea tarea;

    while (cola.pop(tarea)) {
        estado.bloque.store(tarea.numero_bloque, memory_order_relaxed);
        estado.total.store(static_cast<long long>(tarea.datos.size()), memory_order_relaxed);
        estado.procesado.store(0, memory_order_relaxed);
        estado.activo.store(true, memory_order_relaxed);

        procesarBloque(tarea.datos, estado);

        tarea.datos.clear();

        estado.activo.store(false, memory_order_relaxed);
        estado.bloque.store(0, memory_order_relaxed);
    }
}

void construirDicGlobal(vector<unique_ptr<EstadoWorker>>& estados, unordered_map<string, uint32_t>& ids_globales, vector<string>& palabras_globales, vector<vector<uint32_t>>& conversion) {

    size_t total_palabras = 0;
    for (const auto& estado : estados)
        total_palabras += estado->palabras.size();

    ids_globales.max_load_factor(0.80f);
    ids_globales.reserve(total_palabras);
    palabras_globales.reserve(total_palabras);
    conversion.resize(estados.size());

    for (size_t w = 0; w < estados.size(); ++w) {
        EstadoWorker& estado = *estados[w];

        conversion[w].resize(estado.palabras.size());

        for (uint32_t id_local = 0; id_local < estado.palabras.size(); ++id_local) {
            const string& palabra = estado.palabras[id_local];
            auto it = ids_globales.find(palabra);
            uint32_t id_global;

            if (it == ids_globales.end()) {
                id_global = static_cast<uint32_t>(palabras_globales.size());

                palabras_globales.push_back(palabra);
                ids_globales.emplace(palabras_globales.back(), id_global);
            } else {
                id_global = it->second;
            }

            conversion[w][id_local] = id_global;
        }
    }
}

void remapearWorker(EstadoWorker& estado, const vector<uint32_t>& conversion) {
    MapaBigramas nuevo;
    nuevo.max_load_factor(0.80f);
    nuevo.reserve(estado.bigramas.size());

    for (const auto& [clave, conteo] : estado.bigramas) {
        uint32_t local1 = idPrimero(clave);
        uint32_t local2 = idSegundo(clave);

        uint32_t global1 = conversion[local1];
        uint32_t global2 = conversion[local2];

        uint64_t nueva_clave = crearClave(global1, global2);

        nuevo.emplace(nueva_clave, conteo);
    }

    estado.bigramas.clear();
    estado.bigramas.swap(nuevo);

    estado.ids_palabras.clear();
    estado.ids_palabras.rehash(0);

    estado.palabras.clear();
    estado.palabras.shrink_to_fit();
}

void remapearParalelo( vector<unique_ptr<EstadoWorker>>& estados, const vector<vector<uint32_t>>& conversion) {
    vector<thread> hilos;
    hilos.reserve(estados.size());

    for (size_t i = 0; i < estados.size(); ++i) {
        hilos.emplace_back([&, i]() {
            remapearWorker(*estados[i], conversion[i]);
        });
    }

    for (auto& hilo : hilos)
        hilo.join();
}

void fusionarMapas(MapaBigramas& destino, MapaBigramas& origen) {
    if (destino.size() < origen.size())
        destino.swap(origen);

    destino.reserve(destino.size() + origen.size());

    while (!origen.empty()) {
        auto nodo = origen.extract(origen.begin());
        auto resultado = destino.insert(move(nodo));

        if (!resultado.inserted)
            resultado.position->second += resultado.node.mapped();
    }
}

size_t mergeArbolParalelo(vector<unique_ptr<EstadoWorker>>& estados) {
    vector<size_t> activos;

    for (size_t i = 0; i < estados.size(); ++i)
        activos.push_back(i);

    while (activos.size() > 1) {
        vector<size_t> siguientes;
        vector<thread> hilos;

        for (size_t i = 0; i + 1 < activos.size(); i += 2) {
            size_t destino = activos[i];
            size_t origen = activos[i + 1];

            siguientes.push_back(destino);

            hilos.emplace_back([&, destino, origen]() {
                fusionarMapas(
                    estados[destino]->bigramas,
                    estados[origen]->bigramas
                );
            });
        }

        if (activos.size() % 2 != 0)
            siguientes.push_back(activos.back());

        for (auto& hilo : hilos)
            hilo.join();

        activos.swap(siguientes);
    }

    return activos.front();
}

void guardarTop1000(const MapaBigramas& bigramas, const vector<string>& palabras, size_t topN) {
    priority_queue<
        ResultadoTop,
        vector<ResultadoTop>,
        ComparadorTop
    > heap;

    for (const auto& [clave, conteo] : bigramas) {
        if (heap.size() < topN) {
            heap.push({clave, conteo});
        } else if (conteo > heap.top().conteo) {
            heap.pop();
            heap.push({clave, conteo});
        }
    }

    vector<ResultadoTop> top;
    top.reserve(heap.size());

    while (!heap.empty()) {
        top.push_back(heap.top());
        heap.pop();
    }

    sort(top.begin(), top.end(), [](const ResultadoTop& a, const ResultadoTop& b) {
        if (a.conteo != b.conteo)
            return a.conteo > b.conteo;

        return a.clave < b.clave;
    });

    string nombre = "top1000_" + to_string(NUM_WORKERS) + "workers.txt";
    ofstream salida(nombre, ios::binary);

    if (!salida)
        return;

    salida << "TOP\tBIGRAMA\tREPETICIONES\n";

    for (size_t i = 0; i < top.size(); ++i) {
        uint32_t id1 = idPrimero(top[i].clave);
        uint32_t id2 = idSegundo(top[i].clave);

        salida << i + 1 << '\t'
               << palabras[id1] << ' '
               << palabras[id2] << '\t'
               << top[i].conteo << '\n';
    }
}

int main(int argc, char* argv[]) {
    ios_base::sync_with_stdio(false);
    cin.tie(nullptr);

    string nombre_entrada = "wikipedia.txt";

    if (argc >= 2) {
        try {
            NUM_WORKERS = stoi(argv[1]);
        } catch (...) {
            cerr << "El numero de workers debe ser un entero.\n";
            return 1;
        }
    }

    if (argc >= 3)
        nombre_entrada = argv[2];

    auto inicio_total = chrono::steady_clock::now();

    ifstream archivo_entrada(nombre_entrada, ios::binary);

    if (!archivo_entrada) {
        cerr << "No se pudo abrir " << nombre_entrada << "\n";
        return 1;
    }

    constexpr size_t TAMANO_BLOQUE = 128ULL * 1024ULL * 1024ULL;
    constexpr size_t TAMANO_BUFFER = 8ULL * 1024ULL * 1024ULL;

    ColaTareas cola(static_cast<size_t>(max(2, NUM_WORKERS)));

    vector<unique_ptr<EstadoWorker>> estados;
    estados.reserve(NUM_WORKERS);

    for (int i = 0; i < NUM_WORKERS; ++i)
        estados.push_back(make_unique<EstadoWorker>());

    vector<thread> workers;
    workers.reserve(NUM_WORKERS);

    for (int i = 0; i < NUM_WORKERS; ++i)
        workers.emplace_back(worker, ref(cola), ref(*estados[i]));

    atomic<bool> detener_monitor{false};

    thread monitor([&]() {
        while (!detener_monitor.load(memory_order_relaxed)) {
            this_thread::sleep_for(chrono::seconds(5));

            if (detener_monitor.load(memory_order_relaxed))
                break;

            auto ahora = chrono::steady_clock::now();

            long long segundos = chrono::duration_cast<chrono::seconds>(ahora - inicio_total).count();

            cout << "\nProgreso [" << segundos << " s]\n";

            for (int i = 0; i < NUM_WORKERS; ++i) {
                EstadoWorker& e = *estados[i];

                if (!e.activo.load(memory_order_relaxed)) {
                    cout << "Worker " << i + 1 << ": libre\n";
                    continue;
                }

                long long procesado = e.procesado.load(memory_order_relaxed);
                long long total = e.total.load(memory_order_relaxed);

                double porcentaje = total > 0
                    ? 100.0 * static_cast<double>(procesado) / static_cast<double>(total)
                    : 0.0;

                cout << "Worker " << i + 1
                     << " | Bloque " << e.bloque.load(memory_order_relaxed)
                     << " | " << fixed << setprecision(2)
                     << min(100.0, porcentaje) << "%\n";
            }
        }
    });

    vector<char> buffer(TAMANO_BUFFER);

    string acumulador;
    acumulador.reserve(TAMANO_BLOQUE + TAMANO_BUFFER);

    size_t posicion_busqueda = TAMANO_BLOQUE;
    int numero_bloque = 1;

    while (archivo_entrada.read( buffer.data(), static_cast<streamsize>(buffer.size())) || archivo_entrada.gcount() > 0)
    {
        size_t leidos = static_cast<size_t>(archivo_entrada.gcount());

        acumulador.append(buffer.data(), leidos);

        while (acumulador.size() >= TAMANO_BLOQUE) {
            size_t corte = string::npos;

            for (size_t i = posicion_busqueda; i < acumulador.size(); ++i) {
                if (esSeparador(static_cast<unsigned char>(acumulador[i]))) {
                    corte = i + 1;
                    break;
                }
            }

            if (corte == string::npos) {
                posicion_busqueda = acumulador.size();
                break;
            }

            string bloque(acumulador.data(), corte);
            string resto(acumulador.data() + corte, acumulador.size() - corte);

            acumulador = move(resto);
            posicion_busqueda = TAMANO_BLOQUE;

            cola.push({
                numero_bloque++,
                move(bloque)
            });
        }
    }

    if (!acumulador.empty()) {
        cola.push({numero_bloque++, move(acumulador)});
    }

    archivo_entrada.close();
    cola.cerrar();

    for (auto& hilo : workers)
        hilo.join();

    detener_monitor.store(true, memory_order_relaxed);
    monitor.join();

    cout << "Conteo terminado.\n";

    unordered_map<string, uint32_t> ids_globales;
    vector<string> palabras_globales;
    vector<vector<uint32_t>> conversion;

    construirDicGlobal(estados, ids_globales, palabras_globales, conversion);

    ids_globales.clear();
    ids_globales.rehash(0);

    remapearParalelo(estados, conversion);

    conversion.clear();
    conversion.shrink_to_fit();

    size_t indice_final = mergeArbolParalelo(estados);

    guardarTop1000(estados[indice_final]->bigramas, palabras_globales, 1000);

    auto fin_total = chrono::steady_clock::now();

    auto tiempo_total = chrono::duration_cast<chrono::seconds>( fin_total - inicio_total).count();
    
    cout << "Workers utilizados: " << NUM_WORKERS << "\n";
    cout << "Tiempo total: " << tiempo_total / 60<< " min " << tiempo_total % 60 << " s\n";
    return 0;
}