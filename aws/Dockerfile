FROM --platform=linux/amd64 rocker/r-ver:4.4.3

# Install system dependencies

RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake \
    git \
    libcurl4-openssl-dev \
    libfontconfig1-dev \
    libfreetype6-dev \
    libfribidi-dev \
    libgit2-dev \
    libharfbuzz-dev \
    libicu-dev \
    libjpeg-dev \
    libpng-dev \
    libssh2-1-dev \
    libssl-dev \
    libtiff5-dev \
    libuv1-dev \
    libx11-dev \
    libxml2-dev \
    make \
    pandoc \
    zlib1g-dev \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Restore the exact package set recorded in renv.lock (CRAN versions from a
# dated P3M snapshot, GitHub packages at pinned commit SHAs).
# Copying only the lockfile first keeps this layer cached until it changes.

RUN R -e "install.packages('renv', repos = 'https://p3m.dev/cran/__linux__/noble/2025-04-10')"

COPY renv.lock /tmp/renv.lock

RUN R -e "options(timeout=1200); install.packages('duckdb', repos='https://p3m.dev/cran/__linux__/noble/latest')"
RUN R -e "stopifnot(as.character(packageVersion('duckdb')) == '2.0.1')"

RUN R -e "options(timeout=1200); install.packages('paws', repos='https://p3m.dev/cran/__linux__/noble/latest')"
RUN R -e "lf <- jsonlite::fromJSON('/tmp/renv.lock')[['Packages']]; p <- grep('^paws', names(lf), value=TRUE); print(data.frame(pkg=p, installed=vapply(p, function(x) as.character(packageVersion(x)), ''), lockfile=vapply(p, function(x) lf[[x]][['Version']], ''), row.names=NULL))"

RUN R -e "options(timeout=1200, repos=c(CRAN='https://p3m.dev/cran/__linux__/noble/latest')); renv::restore(lockfile='/tmp/renv.lock', library='/usr/local/lib/R/site-library', prompt=FALSE)"

# Install HMISserve from the build context without touching the pinned
# dependencies (the PR's code, or master's code on master builds)

COPY . /tmp/HMISserve

RUN R CMD INSTALL --no-deps /tmp/HMISserve

# Create app directory and set working directory

WORKDIR /app

# Copy the processing script

COPY aws/process_hmis_serve_data.R ./

# Make script executable and add shebang if needed

RUN chmod +x process_hmis_serve_data.R

# Run the script when container starts

CMD ["Rscript", "process_hmis_serve_data.R"]