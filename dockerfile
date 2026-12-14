FROM php:8.2-cli

WORKDIR /var/www/html

# Dependências de sistema e librdkafka para compilar a extensão PHP rdkafka
RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
    unzip \
    pkg-config \
    libssl-dev \
    zlib1g-dev \
    librdkafka-dev \
    && pecl install rdkafka \
    && docker-php-ext-enable rdkafka \
    && rm -rf /var/lib/apt/lists/*

# Instalar Composer a partir da imagem oficial
COPY --from=composer:2 /usr/bin/composer /usr/bin/composer

# Copiar ficheiros do Composer primeiro para aproveitar o cache de camadas
COPY composer.json composer.lock ./
RUN composer install --no-dev --no-interaction --prefer-dist --optimize-autoloader

# Copiar o restante código do projeto
COPY . .

# Por defeito arranca o consumidor; pode ser sobreposto ao correr o container
CMD ["php", "bin/consume.php"]