/*
 *  Copyright 2023 The original authors
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
package dev.morling.onebrc;

import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Ідея: файл ділимо на блоки, кожен потік бере наступний вільний блок і рахує
 * статистику у власній хеш-таблиці. Спільних даних немає, тому блокування не потрібні.
 * Наприкінці результати потоків об'єднуємо в TreeMap.
 */
public class CalculateAverage_lycorisqqq {

    private static final Path FILE = Path.of("./measurements.txt");

    private static final int BLOCK_SIZE = 4 * 1024 * 1024;
    // Назва станції до 100 байтів, далі ";-99.9\n". Беремо із запасом
    private static final int MAX_LINE_LENGTH = 128;

    public static void main(String[] args) throws IOException, InterruptedException {
        List<Worker> workers = new ArrayList<>();

        try (FileChannel channel = FileChannel.open(FILE, StandardOpenOption.READ)) {
            AtomicLong nextBlock = new AtomicLong();
            int threads = Runtime.getRuntime().availableProcessors();

            for (int i = 0; i < threads; i++) {
                Worker worker = new Worker(channel, nextBlock);
                workers.add(worker);
                worker.start();
            }
            for (Worker worker : workers) {
                worker.join();
            }
        }

        for (Worker worker : workers) {
            if (worker.error != null) {
                throw new IllegalStateException("Помилка обробки файлу", worker.error);
            }
        }

        // TreeMap одразу сортує станції за назвою
        Map<String, Station> result = new TreeMap<>();
        for (Worker worker : workers) {
            worker.stations.mergeInto(result);
        }
        // Явно пишемо в UTF-8, щоб назви не залежали від кодування системи
        new PrintStream(System.out, true, StandardCharsets.UTF_8).println(result);
    }

    /** Потік, який обробляє блоки файлу, доки вони не закінчаться. */
    private static final class Worker extends Thread {
        private final FileChannel channel;
        private final AtomicLong nextBlock;
        private final byte[] data = new byte[1 + BLOCK_SIZE + MAX_LINE_LENGTH];
        private final StationTable stations = new StationTable();
        private Throwable error;

        Worker(FileChannel channel, AtomicLong nextBlock) {
            this.channel = channel;
            this.nextBlock = nextBlock;
        }

        @Override
        public void run() {
            try {
                long fileSize = channel.size();
                while (true) {
                    long start = nextBlock.getAndIncrement() * BLOCK_SIZE;
                    if (start >= fileSize) {
                        return;
                    }
                    processBlock(start);
                }
            }
            catch (Throwable e) {
                error = e;
            }
        }

        private void processBlock(long start) {
            // Читаємо на один байт раніше, щоб зрозуміти, чи блок починається з нового рядка
            int before = start == 0 ? 0 : 1;
            int length = read(start - before);
            int position = 0;

            if (before == 1) {
                // Рядок, що почався в попередньому блоці, обробляє попередній блок
                while (position < length && data[position] != '\n') {
                    position++;
                }
                position++;
            }

            // Обробляємо всі рядки, які починаються в цьому блоці
            int end = Math.min(before + BLOCK_SIZE, length);
            while (position < end) {
                position = processLine(position);
            }
        }

        private int read(long filePosition) {
            ByteBuffer buffer = ByteBuffer.wrap(data);
            try {
                while (buffer.hasRemaining()) {
                    int count = channel.read(buffer, filePosition + buffer.position());
                    if (count < 0) {
                        break;
                    }
                }
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return buffer.position();
        }

        /** Розбирає рядок "назва;температура" і повертає позицію наступного рядка. */
        private int processLine(int position) {
            byte[] data = this.data;

            int nameStart = position;
            int hash = 0;
            byte b;
            while ((b = data[position]) != ';') {
                hash = 31 * hash + b;
                position++;
            }
            int nameEnd = position++;

            // Температуру тримаємо цілим числом у десятих: -12.3 -> -123
            boolean negative = data[position] == '-';
            if (negative) {
                position++;
            }
            int temperature = data[position++] - '0';
            if (data[position] != '.') {
                temperature = temperature * 10 + data[position++] - '0';
            }
            position++; // крапка
            temperature = temperature * 10 + data[position++] - '0';

            stations.find(data, nameStart, nameEnd, hash).add(negative ? -temperature : temperature);
            return position + 1; // символ нового рядка
        }
    }

    /** Хеш-таблиця, яка шукає станцію прямо за байтами, без створення String. */
    private static final class StationTable {
        // Станцій не більше 10 000, тому таблиця заповнена менш ніж на третину
        private static final int SIZE = 1 << 15;

        private final Station[] table = new Station[SIZE];

        Station find(byte[] data, int from, int to, int hash) {
            int index = (hash ^ (hash >>> 15)) & (SIZE - 1);
            while (true) {
                Station station = table[index];
                if (station == null) {
                    station = new Station(Arrays.copyOfRange(data, from, to), hash);
                    table[index] = station;
                    return station;
                }
                if (station.hash == hash
                        && Arrays.equals(station.name, 0, station.name.length, data, from, to)) {
                    return station;
                }
                index = (index + 1) & (SIZE - 1); // місце зайняте, пробуємо сусіднє
            }
        }

        void mergeInto(Map<String, Station> result) {
            for (Station station : table) {
                if (station != null) {
                    result.merge(new String(station.name, StandardCharsets.UTF_8), station, Station::merge);
                }
            }
        }
    }

    /** Статистика однієї станції. Усі значення в десятих градуса. */
    private static final class Station {
        private final byte[] name;
        private final int hash;
        private int min = Integer.MAX_VALUE;
        private int max = Integer.MIN_VALUE;
        private long sum;
        private long count;

        Station(byte[] name, int hash) {
            this.name = name;
            this.hash = hash;
        }

        void add(int temperature) {
            min = Math.min(min, temperature);
            max = Math.max(max, temperature);
            sum += temperature;
            count++;
        }

        Station merge(Station other) {
            min = Math.min(min, other.min);
            max = Math.max(max, other.max);
            sum += other.sum;
            count += other.count;
            return this;
        }

        @Override
        public String toString() {
            return min / 10.0 + "/" + round(sum / 10.0, count) + "/" + max / 10.0;
        }
    }

    // Округлення з умови завдання
    private static double round(double sum, double count) {
        final var value = (Math.round(sum * 10.0) / 10.0) / count;
        return Math.round(value * 10.0) / 10.0;
    }
}
